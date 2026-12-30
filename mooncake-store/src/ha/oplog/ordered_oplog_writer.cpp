#include "ha/oplog/ordered_oplog_writer.h"

#include <algorithm>
#include <chrono>
#include <condition_variable>
#include <deque>
#include <iterator>
#include <map>
#include <mutex>
#include <set>
#include <sstream>
#include <thread>
#include <unordered_set>
#include <utility>
#include <vector>

#include <async_simple/Promise.h>

#include "mooncake_logging.h"
#include "ha/oplog/oplog_test_failpoint.h"
#include "ha_metric_manager.h"

namespace mooncake {

struct OrderedOpLogWriter::Impl {
    using DurableWaiters =
        std::multimap<uint64_t, async_simple::Promise<ErrorCode>>;

    using Clock = std::chrono::steady_clock;

    struct PendingEntry {
        OpLogEntry entry;
        DurableCallback callback;
        // Entries committed together via CommitBatch share a non-zero group
        // id and must be sealed into the same batch record.
        uint64_t group{0};
        Clock::time_point committed_at{};
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        Clock::time_point durable_at{};
#endif
    };

    struct StreamBuffer {
        size_t entries{0};
        size_t bytes{0};
    };

    static size_t EntryBytes(const OpLogEntry& entry) {
        return sizeof(entry) + entry.tenant_id.size() + entry.object_key.size() +
               entry.payload.size();
    }

    explicit Impl(OrderedOpLogWriterConfig config, WriteBatchFn write_batch,
                  TerminalCallback terminal_callback)
        : config(std::move(config)),
          write_batch(std::move(write_batch)),
          terminal_callback(std::move(terminal_callback)) {
        if (this->config.max_entries_per_batch == 0) {
            this->config.max_entries_per_batch = 1;
        }
        if (this->config.max_pending_entries == 0) {
            this->config.max_pending_entries = this->config.max_entries_per_batch;
        }
        if (this->config.initial_durable_prefix.last_seq == UINT64_MAX ||
            this->config.initial_durable_prefix.batch_id == UINT64_MAX) {
            accepting = false;
            last_error = ErrorCode::INVALID_PARAMS;
            return;
        }
        next_sequence_id = this->config.initial_durable_prefix.last_seq + 1;
    }

    void PublishRuntime(bool activate = false) {
        if (!activate && runtime_owner == 0) return;
        HAMetricManager::WriterRuntimeSnapshot snapshot;
        snapshot.accepting = accepting;
        snapshot.retry_count = retry_count;
        snapshot.retry_delay_ms = retry_delay_ms;
        snapshot.waiting_slots = open_waiting_slots;
        snapshot.buffered_bytes = buffered_bytes;
        snapshot.committed_queue_depth =
            committed_entries.size() + ready_entries.size();
        snapshot.callback_queue_depth = callback_entries.size();
        snapshot.durable_batch_id = durable_prefix.batch_id;
        snapshot.durable_sequence = durable_prefix.last_seq;
        snapshot.last_error = static_cast<int64_t>(last_error);
        snapshot.terminal_reason = terminal_reason;
        if (!inflight_ranges.empty()) {
            snapshot.stuck_range = inflight_ranges.begin()->second;
        }
        if (activate) {
            runtime_owner =
                HAMetricManager::instance().activate_writer_runtime(snapshot);
        } else {
            HAMetricManager::instance().update_writer_runtime(runtime_owner,
                                                              snapshot);
        }
    }

    void SealCommittedEntriesIfIdle() {
        if (config.partition_write_workers > 1 || batch_busy ||
            committed_entries.empty()) {
            return;
        }
        size_t count = 0;
        size_t bytes = 0;
        while (count < committed_entries.size()) {
            size_t end = count + 1;
            const auto group = committed_entries[count].group;
            while (group != 0 && end < committed_entries.size() &&
                   committed_entries[end].group == group) ++end;
            if (end > config.max_entries_per_batch) break;
            size_t group_bytes = 0;
            for (size_t i = count; i < end; ++i) {
                group_bytes += EntryBytes(committed_entries[i].entry);
            }
            if (config.max_batch_bytes &&
                group_bytes > config.max_batch_bytes - bytes) break;
            bytes += group_bytes;
            count = end;
        }
        // Admission rejects oversized single entries/groups, so progress is
        // always possible without splitting an atomic commit group.
        ready_entries.reserve(count);
        for (size_t i = 0; i < count; ++i) {
            ready_entries.push_back(std::move(committed_entries.front()));
            committed_entries.pop_front();
        }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
        HAMetricManager::instance().set_batch_record_committed_queue_depth(
            committed_entries.size() + ready_entries.size());
#endif
        open_waiting_slots -= count;
        batch_busy = true;
    }

    // An earlier waiting group also claims its streams, even if only one
    // member of that group is busy. This prevents a later entry from passing
    // a multi-stream group on any of its streams.
    void TakePartitionBatch(std::vector<PendingEntry>& entries,
                            std::set<uint32_t>& streams) {
        auto blocked = active_streams;
        auto first = committed_entries.begin();
        auto last = first;
        size_t bytes = 0;
        size_t count = 0;
        while (last != committed_entries.end()) {
            auto end = std::next(last);
            while (last->group != 0 && end != committed_entries.end() &&
                   end->group == last->group) {
                ++end;
            }
            std::set<uint32_t> group_streams;
            size_t group_bytes = 0;
            for (auto it = last; it != end; ++it) {
                const auto& entry = it->entry;
                group_streams.insert(entry.cvm_partition_id);
                group_bytes += EntryBytes(entry);
            }
            if (count == 0) {
                if (std::any_of(group_streams.begin(), group_streams.end(),
                                [&](uint32_t id) { return blocked.contains(id); })) {
                    blocked.insert(group_streams.begin(), group_streams.end());
                    first = last = end;
                    continue;
                }
                streams = group_streams;
            }
            const auto group_count = static_cast<size_t>(std::distance(last, end));
            if (streams != group_streams ||
                group_count > config.max_entries_per_batch - count ||
                (config.max_batch_bytes &&
                 group_bytes > config.max_batch_bytes - bytes)) {
                break;
            }
            count += group_count;
            bytes += group_bytes;
            last = end;
        }
        if (count == 0) return;
        entries.reserve(count);
        std::move(first, last, std::back_inserter(entries));
        committed_entries.erase(first, last);
        open_waiting_slots -= count;
        active_streams.insert(streams.begin(), streams.end());
    }

    // The local sequence still advances over discarded entries. Keep ranges
    // so that waiters created after the batch completes see the same result.
    ErrorCode RejectionAt(uint64_t sequence) const {
        const auto after = rejected_ranges.upper_bound(sequence);
        if (after == rejected_ranges.begin()) return ErrorCode::OK;
        const auto& range = std::prev(after)->second;
        return sequence <= range.last ? range.error : ErrorCode::OK;
    }

    void RecordRejection(const OpLogEntry& entry, ErrorCode error) {
        const auto sequence = entry.sequence_id;
        auto next = rejected_ranges.lower_bound(sequence);
        uint64_t first = sequence;
        uint64_t last = sequence;
        if (next != rejected_ranges.begin()) {
            const auto previous = std::prev(next);
            if (previous->second.last + 1 == sequence &&
                previous->second.error == error) {
                first = previous->first;
                rejected_ranges.erase(previous);
            }
        }
        if (next != rejected_ranges.end() && sequence + 1 == next->first &&
            next->second.error == error) {
            last = next->second.last;
            rejected_ranges.erase(next);
        }
        rejected_ranges.emplace(first, RejectedRange{last, error});
        ReleaseEntry(entry);
    }

    bool IsStreamAdmissionPaused(uint32_t id) const {
        constexpr auto kRetryBufferWindow = std::chrono::seconds(1);
        const auto found = stream_retry_started.find(id);
        return found != stream_retry_started.end() &&
               Clock::now() - found->second >= kRetryBufferWindow;
    }

    bool CanBufferStream(uint32_t id, StreamBuffer added) const {
        if (config.partition_write_workers <= 1) return true;
        const auto found = pending_by_partition.find(id);
        const auto used = found == pending_by_partition.end()
                              ? StreamBuffer{}
                              : found->second;
        // Keep room for another stream even before a blocked transaction
        // returns its first error. Honor a full atomic batch when an explicit
        // queue or byte budget is too small to fit two maximum-sized batches.
        const auto slots = config.max_pending_entries;
        const auto batch_slots = config.max_entries_per_batch;
        if (slots > batch_slots &&
            used.entries + added.entries >
                std::max(batch_slots, slots - batch_slots)) {
            return false;
        }
        const auto bytes = config.max_buffered_bytes;
        const auto batch_bytes = config.max_batch_bytes;
        return batch_bytes == 0 || bytes <= batch_bytes ||
               used.bytes + added.bytes <=
                   std::max(batch_bytes, bytes - batch_bytes);
    }

    void ChargeEntry(const OpLogEntry& entry, size_t bytes) {
        buffered_bytes += bytes;
        if (entry.cvm_partition_id != UINT32_MAX ||
            config.partition_write_workers > 1) {
            auto& stream = pending_by_partition[entry.cvm_partition_id];
            ++stream.entries;
            stream.bytes += bytes;
        }
    }

    void ReleaseEntry(const OpLogEntry& entry) {
        const auto bytes = EntryBytes(entry);
        buffered_bytes -= bytes;
        const auto pending = pending_by_partition.find(entry.cvm_partition_id);
        if (pending != pending_by_partition.end()) {
            pending->second.bytes -= bytes;
            if (--pending->second.entries == 0) {
                pending_by_partition.erase(pending);
            }
        }
    }

    // Called with mutex held. Extracting nodes avoids allocating while
    // advancing the prefix and leaves later waiters untouched.
    std::map<ErrorCode, DurableWaiters> TakeCoveredWaiters() {
        std::map<ErrorCode, DurableWaiters> covered;
        auto end = durable_waiters.upper_bound(durable_prefix.last_seq);
        for (auto it = durable_waiters.begin(); it != end;) {
            auto current = it++;
            covered[RejectionAt(current->first)].insert(
                durable_waiters.extract(current));
        }
        return covered;
    }

    bool IsSettled(uint64_t sequence) const {
        if (sequence <= durable_prefix.last_seq) return true;
        const auto next = settled_batches.upper_bound(sequence);
        return next != settled_batches.begin() &&
               sequence <= std::prev(next)->second;
    }

    // Batch tokens are contiguous within a dispatch. Independent batches can
    // finish out of order, so a waiter can also be covered beyond the prefix.
    std::map<ErrorCode, DurableWaiters> SettlePartitionBatch(
        const OpLogBatchRecord& batch) {
        uint64_t first = batch.first_seq;
        uint64_t last = batch.last_seq;
        auto next = settled_batches.lower_bound(first);
        if (next != settled_batches.begin()) {
            const auto previous = std::prev(next);
            if (previous->second + 1 == first) {
                first = previous->first;
                settled_batches.erase(previous);
            }
        }
        if (next != settled_batches.end() && last + 1 == next->first) {
            last = next->second;
            settled_batches.erase(next);
        }
        if (first == durable_prefix.last_seq + 1) {
            durable_prefix.last_seq = last;
        } else {
            settled_batches.emplace(first, last);
        }
        durable_prefix.batch_id = std::max(durable_prefix.batch_id, batch.batch_id);
        auto completed = TakeCoveredWaiters();
        auto end = durable_waiters.upper_bound(batch.last_seq);
        for (auto it = durable_waiters.lower_bound(batch.first_seq); it != end;) {
            auto current = it++;
            completed[RejectionAt(current->first)].insert(
                durable_waiters.extract(current));
        }
        return completed;
    }

    // A continuation may run inline and reenter the writer, so never call
    // this while holding mutex.
    static void CompleteWaiters(DurableWaiters waiters, ErrorCode error) {
        for (auto& waiter : waiters) {
            waiter.second.setValue(ErrorCode{error});
        }
    }

    void EnterTerminalState(ErrorCode error,
                            OrderedOpLogWriterTerminalReason reason) {
        TerminalCallback callback;
        std::optional<OrderedOpLogWriterTerminalState> state;
        DurableWaiters waiters;
        {
            std::lock_guard<std::mutex> lock(mutex);
            if (stop_requested || terminal_state.has_value()) {
                return;
            }
            terminal_state = {
                .error = error,
                .reason = reason,
                .durable_prefix = durable_prefix,
                .occurred_at_ms = static_cast<uint64_t>(
                    std::chrono::duration_cast<std::chrono::milliseconds>(
                        std::chrono::system_clock::now().time_since_epoch())
                        .count())};
            accepting = false;
            last_error = error;
            retry_delay_ms = 0;
            terminal_reason =
                reason == OrderedOpLogWriterTerminalReason::kRetryTimeout
                    ? "retry_timeout"
                : reason == OrderedOpLogWriterTerminalReason::kFenced
                    ? "fenced"
                    : "non_retryable_write_error";
            PublishRuntime();
            callback = terminal_callback;
            state = terminal_state;
            waiters.swap(durable_waiters);
        }
        cv.notify_all();
        CompleteWaiters(std::move(waiters), error);
        if (callback) {
            callback(*state);
        }
    }

    OrderedOpLogWriterConfig config;
    WriteBatchFn write_batch;
    TerminalCallback terminal_callback;
    std::optional<OrderedOpLogWriterTerminalState> terminal_state;
    mutable std::mutex mutex;
    std::condition_variable cv;
    bool accepting{true};
    bool running{false};
    bool stop_requested{false};
    bool callback_stop_requested{false};
    ErrorCode last_error{ErrorCode::OK};
    uint64_t retry_count{0};
    uint64_t runtime_owner{0};
    uint64_t retry_delay_ms{0};
    std::string terminal_reason;
    std::map<uint64_t, std::pair<uint64_t, uint64_t>> inflight_ranges;
    uint64_t next_reservation_id{1};
    uint64_t next_sequence_id{1};
    uint64_t next_group_id{1};
    uint64_t next_partition_batch_id{config.initial_durable_prefix.batch_id + 1};
    DurablePrefix durable_prefix{config.initial_durable_prefix};
    std::map<uint64_t, uint64_t> settled_batches;
    DurableWaiters durable_waiters;
    struct RejectedRange {
        uint64_t last;
        ErrorCode error;
    };
    std::map<uint64_t, RejectedRange> rejected_ranges;
    size_t open_waiting_slots{0};
    size_t buffered_bytes{0};
    std::map<uint32_t, StreamBuffer> pending_by_partition;
    std::unordered_set<uint64_t> active_reservations;
    std::deque<PendingEntry> committed_entries;
    std::vector<PendingEntry> ready_entries;
    std::set<uint32_t> active_streams;
    std::map<uint32_t, Clock::time_point> stream_retry_started;
    bool batch_busy{false};
    std::deque<PendingEntry> callback_entries;
    std::vector<std::thread> writer_threads;
    std::thread callback_thread;
};

namespace {

bool IsRetryableWriteError(ErrorCode error) {
    return error == ErrorCode::ETCD_OPERATION_ERROR ||
           error == ErrorCode::ETCD_CTX_CANCELLED ||
           error == ErrorCode::PERSISTENT_FAIL;
}

}  // namespace

OrderedOpLogWriter::Reservation::Reservation() = default;

OrderedOpLogWriter::Reservation::Reservation(OrderedOpLogWriter* writer,
                                             uint64_t id, uint64_t slots)
    : writer_(writer), id_(id), slots_(slots) {}

OrderedOpLogWriter::Reservation::Reservation(Reservation&& other) noexcept
    : writer_(other.writer_), id_(other.id_), slots_(other.slots_) {
    other.writer_ = nullptr;
    other.id_ = 0;
    other.slots_ = 0;
}

OrderedOpLogWriter::Reservation& OrderedOpLogWriter::Reservation::operator=(
    Reservation&& other) noexcept {
    if (this != &other) {
        if (writer_ != nullptr) {
            writer_->Abort(std::move(*this));
        }
        writer_ = other.writer_;
        id_ = other.id_;
        slots_ = other.slots_;
        other.writer_ = nullptr;
        other.id_ = 0;
        other.slots_ = 0;
    }
    return *this;
}

OrderedOpLogWriter::Reservation::~Reservation() {
    if (writer_ != nullptr) {
        writer_->Abort(std::move(*this));
    }
}

OrderedOpLogWriter::PendingHandle::PendingHandle() = default;

OrderedOpLogWriter::PendingHandle::PendingHandle(uint64_t sequence_id)
    : sequence_id_(sequence_id) {}

uint64_t OrderedOpLogWriter::PendingHandle::sequence_id() const {
    return sequence_id_;
}

OrderedOpLogWriter::OrderedOpLogWriter(OrderedOpLogWriterConfig config,
                                       WriteBatchFn write_batch,
                                       TerminalCallback terminal_callback)
    : impl_(std::make_unique<Impl>(std::move(config), std::move(write_batch),
                                   std::move(terminal_callback))) {}

void OrderedOpLogWriter::ActivateRuntimeMetrics() {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->runtime_owner == 0) impl_->PublishRuntime(true);
}

OrderedOpLogWriter::~OrderedOpLogWriter() { Stop(); }

tl::expected<OrderedOpLogWriter::Reservation, ErrorCode>
OrderedOpLogWriter::Reserve() {
    return ReserveBatch(1);
}

tl::expected<OrderedOpLogWriter::Reservation, ErrorCode>
OrderedOpLogWriter::ReserveBatch(size_t entry_count) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->terminal_state.has_value()) {
        return tl::make_unexpected(impl_->terminal_state->error);
    }
    if (!impl_->accepting) {
        return tl::make_unexpected(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    if (entry_count == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    const auto pending_limit = impl_->config.max_pending_entries;
    if (entry_count > impl_->config.max_entries_per_batch ||
        entry_count > pending_limit ||
        impl_->open_waiting_slots > pending_limit - entry_count) {
        return tl::make_unexpected(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    const uint64_t id = impl_->next_reservation_id++;
    impl_->active_reservations.insert(id);
    impl_->open_waiting_slots += entry_count;
    impl_->PublishRuntime();
    return Reservation(this, id, entry_count);
}

tl::expected<OrderedOpLogWriter::PendingHandle, ErrorCode>
OrderedOpLogWriter::Commit(Reservation&& reservation, OpLogEntry entry,
                           DurableCallback callback) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (reservation.writer_ != this ||
        impl_->active_reservations.erase(reservation.id_) == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto reject_reservation =
        [&](ErrorCode error) -> tl::expected<PendingHandle, ErrorCode> {
        impl_->open_waiting_slots -= reservation.slots_;
        reservation.writer_ = nullptr;
        reservation.id_ = 0;
        reservation.slots_ = 0;
        impl_->PublishRuntime();
        return tl::make_unexpected(error);
    };
    if (impl_->terminal_state.has_value()) {
        return reject_reservation(impl_->terminal_state->error);
    }
    if (impl_->stop_requested) {
        return reject_reservation(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    std::string reason;
    if (!ValidateOpLogBatchEntry(entry, &reason)) {
        return reject_reservation(ErrorCode::INVALID_PARAMS);
    }
    if (impl_->config.prepare_entry) {
        const auto err = impl_->config.prepare_entry(entry);
        if (err != ErrorCode::OK) {
            return reject_reservation(err);
        }
    }
    if (impl_->IsStreamAdmissionPaused(entry.cvm_partition_id)) {
        return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    const size_t bytes = Impl::EntryBytes(entry);
    if (impl_->config.max_batch_bytes &&
        bytes > impl_->config.max_batch_bytes) {
        return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    if (const size_t cap = impl_->config.max_buffered_bytes;
        cap && bytes > cap - impl_->buffered_bytes) {
        return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    if (!impl_->CanBufferStream(entry.cvm_partition_id, {1, bytes})) {
        return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    impl_->ChargeEntry(entry, bytes);
    reservation.writer_ = nullptr;
    reservation.id_ = 0;
    reservation.slots_ = 0;
    entry.timestamp_ms = 0;
    entry.checksum = ComputeOpLogChecksum(entry.payload);
    entry.prefix_hash = 0;
    entry.sequence_id = impl_->next_sequence_id++;
    const uint64_t sequence_id = entry.sequence_id;
    Impl::PendingEntry pending{.entry = std::move(entry),
                               .callback = std::move(callback)};
    pending.committed_at = Impl::Clock::now();
    impl_->committed_entries.push_back(std::move(pending));
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    HAMetricManager::instance().set_batch_record_committed_queue_depth(
        impl_->committed_entries.size() + impl_->ready_entries.size());
#endif
    impl_->SealCommittedEntriesIfIdle();
    impl_->PublishRuntime();
    impl_->cv.notify_all();
    return PendingHandle(sequence_id);
}

tl::expected<std::vector<OrderedOpLogWriter::PendingHandle>, ErrorCode>
OrderedOpLogWriter::CommitBatch(Reservation&& reservation,
                                std::vector<OpLogEntry> entries,
                                DurableCallback callback) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (reservation.writer_ != this ||
        impl_->active_reservations.erase(reservation.id_) == 0) {
        return tl::make_unexpected(ErrorCode::INVALID_PARAMS);
    }
    auto reject_reservation = [&](ErrorCode error)
        -> tl::expected<std::vector<PendingHandle>, ErrorCode> {
        impl_->open_waiting_slots -= reservation.slots_;
        reservation.writer_ = nullptr;
        reservation.id_ = 0;
        reservation.slots_ = 0;
        impl_->PublishRuntime();
        return tl::make_unexpected(error);
    };
    if (entries.empty() || entries.size() != reservation.slots_) {
        return reject_reservation(ErrorCode::INVALID_PARAMS);
    }
    if (impl_->terminal_state.has_value()) {
        return reject_reservation(impl_->terminal_state->error);
    }
    if (impl_->stop_requested) {
        return reject_reservation(ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    size_t bytes = 0;
    std::map<uint32_t, Impl::StreamBuffer> stream_buffers;
    for (auto& entry : entries) {
        std::string reason;
        if (!ValidateOpLogBatchEntry(entry, &reason)) {
            return reject_reservation(ErrorCode::INVALID_PARAMS);
        }
        if (impl_->config.prepare_entry) {
            const auto err = impl_->config.prepare_entry(entry);
            if (err != ErrorCode::OK) {
                return reject_reservation(err);
            }
        }
        if (impl_->IsStreamAdmissionPaused(entry.cvm_partition_id)) {
            return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
        }
        const auto entry_bytes = Impl::EntryBytes(entry);
        bytes += entry_bytes;
        if (impl_->config.partition_write_workers > 1) {
            auto& stream = stream_buffers[entry.cvm_partition_id];
            ++stream.entries;
            stream.bytes += entry_bytes;
        }
    }
    if (impl_->config.max_batch_bytes &&
        bytes > impl_->config.max_batch_bytes) {
        return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    if (const size_t cap = impl_->config.max_buffered_bytes;
        cap && bytes > cap - impl_->buffered_bytes) {
        return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
    }
    for (const auto& [id, stream] : stream_buffers) {
        if (!impl_->CanBufferStream(id, stream)) {
            return reject_reservation(ErrorCode::TASK_PENDING_LIMIT_EXCEEDED);
        }
    }
    reservation.writer_ = nullptr;
    reservation.id_ = 0;
    reservation.slots_ = 0;
    const uint64_t group = impl_->next_group_id++;
    std::vector<PendingHandle> handles;
    handles.reserve(entries.size());
    for (auto& entry : entries) {
        entry.timestamp_ms = 0;
        entry.checksum = ComputeOpLogChecksum(entry.payload);
        entry.prefix_hash = 0;
        entry.sequence_id = impl_->next_sequence_id++;
        handles.push_back(PendingHandle(entry.sequence_id));
        impl_->ChargeEntry(entry, Impl::EntryBytes(entry));
        Impl::PendingEntry pending{.entry = std::move(entry),
                                   .callback = callback};
        pending.group = group;
        pending.committed_at = Impl::Clock::now();
        impl_->committed_entries.push_back(std::move(pending));
    }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
    HAMetricManager::instance().set_batch_record_committed_queue_depth(
        impl_->committed_entries.size() + impl_->ready_entries.size());
#endif
    impl_->SealCommittedEntriesIfIdle();
    impl_->PublishRuntime();
    impl_->cv.notify_all();
    return handles;
}

void OrderedOpLogWriter::Abort(Reservation&& reservation) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (reservation.writer_ == this &&
        impl_->active_reservations.erase(reservation.id_) != 0) {
        impl_->open_waiting_slots -= reservation.slots_;
    }
    reservation.writer_ = nullptr;
    reservation.id_ = 0;
    reservation.slots_ = 0;
    impl_->PublishRuntime();
}

async_simple::Future<ErrorCode> OrderedOpLogWriter::AwaitDurable(
    uint64_t sequence) {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->IsSettled(sequence)) {
        return async_simple::makeReadyFuture<ErrorCode>(
            impl_->RejectionAt(sequence));
    }
    if (impl_->terminal_state.has_value()) {
        return async_simple::makeReadyFuture<ErrorCode>(
            ErrorCode{impl_->terminal_state->error});
    }
    if (impl_->stop_requested) {
        return async_simple::makeReadyFuture<ErrorCode>(
            ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS);
    }
    async_simple::Promise<ErrorCode> promise;
    auto future = promise.getFuture();
    impl_->durable_waiters.emplace(sequence, std::move(promise));
    return future;
}

bool OrderedOpLogWriter::IsAccepting() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->accepting &&
           impl_->open_waiting_slots < impl_->config.max_pending_entries &&
           (!impl_->config.max_buffered_bytes ||
            impl_->buffered_bytes < impl_->config.max_buffered_bytes);
}

bool OrderedOpLogWriter::IsPartitionDrained(uint32_t partition_id) const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return partition_id == UINT32_MAX ||
           !impl_->pending_by_partition.contains(partition_id);
}

bool OrderedOpLogWriter::IsCallbackThread() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->callback_thread.joinable() &&
           impl_->callback_thread.get_id() == std::this_thread::get_id();
}

ErrorCode OrderedOpLogWriter::LastError() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->last_error;
}

std::optional<OrderedOpLogWriterTerminalState>
OrderedOpLogWriter::GetTerminalState() const {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    return impl_->terminal_state;
}

void OrderedOpLogWriter::SetTerminalCallback(TerminalCallback callback) {
    std::optional<OrderedOpLogWriterTerminalState> terminal;
    TerminalCallback notify;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->terminal_callback = std::move(callback);
        notify = impl_->terminal_callback;
        terminal = impl_->terminal_state;
    }
    if (terminal && notify) {
        notify(*terminal);
    }
}

ErrorCode OrderedOpLogWriter::WaitDurable(
    uint64_t sequence_id, std::chrono::milliseconds warning_interval) {
    warning_interval = std::max(warning_interval, std::chrono::milliseconds(1));
    std::unique_lock<std::mutex> lock(impl_->mutex);
    if (sequence_id == 0 || sequence_id >= impl_->next_sequence_id)
        return ErrorCode::INVALID_PARAMS;
    // Accepted entries cannot be cancelled. In particular, callbacks may
    // submit allocator updates and wait here: the storage thread, rather
    // than another callback, advances this predicate.
    while (!impl_->cv.wait_for(lock, warning_interval, [&] {
        return impl_->IsSettled(sequence_id) ||
               impl_->terminal_state.has_value() || impl_->stop_requested;
    })) {
        MC_LOG(WARNING) << "Still waiting for durable OpLog, sequence_id="
                        << sequence_id << ", writer_error=" << impl_->last_error;
    }
    if (!impl_->IsSettled(sequence_id)) {
        return impl_->terminal_state ? impl_->terminal_state->error
                                     : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    return impl_->RejectionAt(sequence_id);
}

void OrderedOpLogWriter::Start() {
    std::lock_guard<std::mutex> lock(impl_->mutex);
    if (impl_->running || impl_->stop_requested) {
        return;
    }
    impl_->callback_stop_requested = false;
    impl_->running = true;
    impl_->callback_thread = std::thread([this] {
        while (true) {
            Impl::PendingEntry callback_entry;
            {
                std::unique_lock<std::mutex> lock(impl_->mutex);
                impl_->cv.wait(lock, [&] {
                    return impl_->callback_stop_requested ||
                           !impl_->callback_entries.empty();
                });
                if (impl_->callback_stop_requested &&
                    impl_->callback_entries.empty()) {
                    return;
                }
                callback_entry = std::move(impl_->callback_entries.front());
                impl_->callback_entries.pop_front();
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                HAMetricManager::instance()
                    .set_batch_record_callback_queue_depth(
                        impl_->callback_entries.size());
#endif
                impl_->PublishRuntime();
            }
            if (callback_entry.callback) {
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto callback_started_at = Impl::Clock::now();
                const auto latency_us =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        callback_started_at - callback_entry.durable_at)
                        .count();
                HAMetricManager::instance()
                    .observe_batch_record_callback_latency_us(latency_us);
#endif
                callback_entry.callback(callback_entry.entry);
            }
            std::lock_guard<std::mutex> lock(impl_->mutex);
            impl_->ReleaseEntry(callback_entry.entry);
            impl_->PublishRuntime();
        }
    });
    const bool parallel = impl_->config.partition_write_workers > 1;
    const auto write = [this, parallel] {
        while (true) {
            std::vector<Impl::PendingEntry> entries;
            std::set<uint32_t> streams;
            DurablePrefix expected_prefix;
            uint64_t batch_id = 0;
            {
                std::unique_lock<std::mutex> lock(impl_->mutex);
                impl_->cv.wait(lock, [&] {
                    if (parallel && !impl_->stop_requested &&
                        !impl_->terminal_state) {
                        impl_->TakePartitionBatch(entries, streams);
                    }
                    return impl_->stop_requested ||
                           impl_->terminal_state ||
                           (parallel ? !entries.empty()
                                     : !impl_->ready_entries.empty());
                });
                if (impl_->terminal_state ||
                    (impl_->stop_requested &&
                     (parallel || impl_->ready_entries.empty()))) {
                    return;
                }
                if (!parallel) {
                    entries = std::move(impl_->ready_entries);
                    impl_->ready_entries.clear();
                    expected_prefix = impl_->durable_prefix;
                }
                batch_id = parallel ? impl_->next_partition_batch_id++
                                    : expected_prefix.batch_id + 1;
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                HAMetricManager::instance()
                    .set_batch_record_committed_queue_depth(
                        impl_->committed_entries.size());
#endif
                impl_->inflight_ranges.emplace(
                    batch_id, std::make_pair(entries.front().entry.sequence_id,
                                            entries.back().entry.sequence_id));
                impl_->PublishRuntime();
            }

            OpLogBatchRecord batch;
            batch.batch_id = batch_id;
            batch.first_seq = entries.front().entry.sequence_id;
            batch.last_seq = entries.back().entry.sequence_id;
            batch.entries.reserve(entries.size());
            for (auto& entry : entries) {
                batch.entries.push_back(std::move(entry.entry));
            }

            constexpr auto kInitialRetryDelay = std::chrono::milliseconds(1);
            constexpr auto kMaxRetryDelay = std::chrono::milliseconds(1000);
            auto retry_delay = kInitialRetryDelay;
            const auto first_attempt = std::chrono::steady_clock::now();
            auto next_retry_log = first_attempt;
            size_t attempts = 0;
            std::optional<std::chrono::steady_clock::time_point> retry_deadline;
            bool retry_attempt = false;
            std::optional<OpLogBatchRecord> surviving;
            std::vector<ErrorCode> rejected;
            ErrorCode last_attempt_error = ErrorCode::OK;

            while (true) {
                TestFailPoint::Wait("batch_before_txn");
                if (retry_attempt) {
                    std::optional<ErrorCode> timeout_error;
                    {
                        std::lock_guard<std::mutex> lock(impl_->mutex);
                        if (impl_->stop_requested || impl_->terminal_state) {
                            return;
                        }
                        if (retry_deadline.has_value() &&
                            std::chrono::steady_clock::now() >=
                                *retry_deadline) {
                            timeout_error = last_attempt_error;
                        }
                    }
                    if (timeout_error.has_value()) {
                        impl_->EnterTerminalState(
                            *timeout_error,
                            OrderedOpLogWriterTerminalReason::kRetryTimeout);
                        return;
                    }
                }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto txn_started_at = Impl::Clock::now();
#endif
                const auto& attempt = surviving ? *surviving : batch;
                ++attempts;
                ErrorCode err = attempt.entries.empty()
                                    ? ErrorCode::OK
                                    : impl_->write_batch(attempt,
                                                         expected_prefix);
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                const auto txn_latency_us =
                    std::chrono::duration_cast<std::chrono::microseconds>(
                        Impl::Clock::now() - txn_started_at)
                        .count();
                HAMetricManager::instance().observe_batch_record_txn_latency_us(
                    txn_latency_us);
#endif
                if (err == ErrorCode::OK) {
                    std::map<ErrorCode, Impl::DurableWaiters> waiters;
                    TestFailPoint::Wait("batch_txn_succeeded_before_callback");
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                    const auto durable_at = Impl::Clock::now();
                    for (size_t i = 0; i < entries.size(); ++i) {
                        if (!rejected.empty() && rejected[i] != ErrorCode::OK) {
                            continue;
                        }
                        const auto& entry = entries[i];
                        HAMetricManager::instance()
                            .observe_batch_record_commit_to_durable_us(
                                std::chrono::duration_cast<
                                    std::chrono::microseconds>(
                                    durable_at - entry.committed_at)
                                    .count());
                    }
#endif
                    {
                        std::lock_guard<std::mutex> lock(impl_->mutex);
                        impl_->last_error = ErrorCode::OK;
                        impl_->accepting =
                            !impl_->stop_requested && !impl_->terminal_state;
                        impl_->retry_delay_ms = 0;
                        impl_->inflight_ranges.erase(batch.batch_id);
                        for (size_t i = 0; i < entries.size(); ++i) {
                            if (!rejected.empty() &&
                                rejected[i] != ErrorCode::OK) {
                                impl_->RecordRejection(batch.entries[i],
                                                       rejected[i]);
                                continue;
                            }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                            entries[i].durable_at = durable_at;
#endif
                            entries[i].entry = batch.entries[i];
                            impl_->callback_entries.push_back(
                                std::move(entries[i]));
                        }
                        if (parallel) {
                            waiters = impl_->SettlePartitionBatch(batch);
                            for (const auto stream : streams) {
                                impl_->active_streams.erase(stream);
                                impl_->stream_retry_started.erase(stream);
                            }
                        } else {
                            impl_->durable_prefix = {.batch_id = batch.batch_id,
                                                     .last_seq = batch.last_seq};
                            waiters = impl_->TakeCoveredWaiters();
                        }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                        auto& metrics = HAMetricManager::instance();
                        if (!attempt.entries.empty()) {
                            metrics.inc_batch_record_durable_batches();
                            metrics.inc_batch_record_durable_entries(
                                attempt.entries.size());
                            metrics.observe_batch_record_batch_entries(
                                attempt.entries.size());
                        }
                        metrics.set_batch_record_last_batch_id(
                            impl_->durable_prefix.batch_id);
                        metrics.set_batch_record_durable_sequence(
                            impl_->durable_prefix.last_seq);
                        metrics.set_batch_record_callback_queue_depth(
                            impl_->callback_entries.size());
#endif
                        impl_->batch_busy = false;
                        impl_->SealCommittedEntriesIfIdle();
                        impl_->PublishRuntime();
                    }
                    impl_->cv.notify_all();
                    for (auto& [error, completed] : waiters) {
                        Impl::CompleteWaiters(std::move(completed), error);
                    }
                    break;
                }

                const auto write_error = err;
                const auto retry_now = std::chrono::steady_clock::now();
                const bool log_retry = retry_now >= next_retry_log;
                const char* recheck = "not_applicable";
                bool filtered_entries = false;
                if ((err == ErrorCode::ETCD_TRANSACTION_FAIL ||
                     err == ErrorCode::INCOMPLETE_OPLOG_CATCH_UP) &&
                    impl_->config.find_rejected_entries) {
                    const auto failures =
                        impl_->config.find_rejected_entries(attempt);
                    err = failures ? ErrorCode::ETCD_OPERATION_ERROR
                                   : failures.error();
                    recheck = !failures ? "failed" :
                              failures->empty() ? "no_rejected_entries" :
                                                  "rejected_entries";
                    if (failures && !failures->empty()) {
                        // Keep every entry of an atomic commit group together.
                        // Local sequence ids map back to the original batch.
                        rejected.resize(batch.entries.size(), ErrorCode::OK);
                        std::map<std::pair<uint64_t, size_t>, ErrorCode> groups;
                        for (const auto& failure : *failures) {
                            const auto original =
                                attempt.entries.at(failure.index).sequence_id -
                                batch.first_seq;
                            // A standalone entry has its own local token; a
                            // grouped entry uses the shared atomic group id.
                            const auto group = entries[original].group;
                            groups.try_emplace(
                                std::make_pair(group, group == 0 ? original : 0),
                                failure.error);
                        }
                        OpLogBatchRecord filtered;
                        filtered.batch_id = batch.batch_id;
                        // The Submaster backend resequences each surviving stream.
                        filtered.first_seq = batch.first_seq;
                        filtered.last_seq = batch.last_seq;
                        for (size_t i = 0; i < entries.size(); ++i) {
                            const auto id = entries[i].group;
                            const auto group =
                                groups.find({id, id == 0 ? i : 0});
                            if (group != groups.end() && rejected[i] == ErrorCode::OK) {
                                rejected[i] = group->second;
                                if (impl_->config.on_rejected) {
                                    impl_->config.on_rejected(batch.entries[i],
                                                              rejected[i]);
                                }
                            }
                            if (rejected[i] == ErrorCode::OK) {
                                filtered.entries.push_back(batch.entries[i]);
                            }
                        }
                        surviving = std::move(filtered);
                        filtered_entries = true;
                    }
                }
                if (log_retry) {
                    next_retry_log = retry_now + std::chrono::seconds(30);
                    std::map<uint32_t, size_t> entries_by_partition;
                    for (const auto& entry : batch.entries) {
                        ++entries_by_partition[entry.cvm_partition_id];
                    }
                    std::ostringstream streams;
                    for (const auto& [partition, count] : entries_by_partition) {
                        if (partition != entries_by_partition.begin()->first) {
                            streams << ',';
                        }
                        if (partition == UINT32_MAX) {
                            streams << "global";
                        } else {
                            streams << partition;
                        }
                        streams << ':' << count;
                    }
                    const size_t partition_count =
                        entries_by_partition.size() -
                        entries_by_partition.contains(UINT32_MAX);
                    LOG(WARNING) << "event=oplog_batch_write_unresolved batch_id="
                                 << batch.batch_id << " partitions="
                                 << partition_count << " stream_entries="
                                 << streams.str() << " entries="
                                 << batch.entries.size() << " attempts="
                                 << attempts << " oldest_wait_ms="
                                 << std::chrono::duration_cast<
                                        std::chrono::milliseconds>(
                                        retry_now - entries.front().committed_at)
                                        .count()
                                 << " retry_age_ms="
                                 << std::chrono::duration_cast<
                                        std::chrono::milliseconds>(
                                        retry_now - first_attempt)
                                        .count()
                                 << " write_error=" << write_error
                                 << " recheck=" << recheck
                                 << " result=" << err;
                }
                if (filtered_entries) continue;
                if (!IsRetryableWriteError(err)) {
                    const auto reason =
                        err == ErrorCode::ETCD_TRANSACTION_FAIL
                            ? OrderedOpLogWriterTerminalReason::kFenced
                            : OrderedOpLogWriterTerminalReason::
                                  kNonRetryableWriteError;
                    impl_->EnterTerminalState(err, reason);
                    return;
                }
                {
                    std::unique_lock<std::mutex> lock(impl_->mutex);
                    if (impl_->stop_requested || impl_->terminal_state) {
                        return;
                    }
#ifdef MOONCAKE_ENABLE_OPLOG_PERF_METRICS
                    HAMetricManager::instance().inc_batch_record_retries();
#endif
                    ++impl_->retry_count;
                    impl_->last_error = err;
                    last_attempt_error = err;
                    if (parallel) {
                        // Preserve the immutable unresolved batch and block
                        // new admission on its streams once the buffer
                        // window has elapsed. Existing groups retain order.
                        for (const auto stream : streams) {
                            impl_->stream_retry_started.try_emplace(
                                stream, first_attempt);
                        }
                    }
                    if (!impl_->config.buffer_during_retry) {
                        impl_->accepting = false;
                    }
                    impl_->retry_delay_ms = retry_delay.count();
                    impl_->PublishRuntime();
                    if (!retry_deadline.has_value() &&
                        impl_->config.retry_timeout.count() > 0) {
                        retry_deadline = std::chrono::steady_clock::now() +
                                         impl_->config.retry_timeout;
                    }
                    if (impl_->stop_requested ||
                        impl_->cv.wait_for(lock, retry_delay, [this] {
                            return impl_->stop_requested ||
                                   impl_->terminal_state.has_value();
                        })) {
                        return;
                    }
                }
                retry_delay = std::min(retry_delay * 2, kMaxRetryDelay);
                retry_attempt = true;
            }
        }
    };
    for (size_t i = 0; i < std::max<size_t>(1, impl_->config.partition_write_workers);
         ++i) {
        impl_->writer_threads.emplace_back(write);
    }
}

void OrderedOpLogWriter::Stop() {
    bool running;
    Impl::DurableWaiters waiters;
    ErrorCode waiter_error;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->accepting = false;
        impl_->stop_requested = true;
        impl_->retry_delay_ms = 0;
        impl_->PublishRuntime();
        running = impl_->running;
        waiters.swap(impl_->durable_waiters);
        waiter_error = impl_->terminal_state.has_value()
                           ? impl_->terminal_state->error
                           : ErrorCode::UNAVAILABLE_IN_CURRENT_STATUS;
    }
    impl_->cv.notify_all();
    Impl::CompleteWaiters(std::move(waiters), waiter_error);
    if (!running) {
        return;
    }
    for (auto& writer : impl_->writer_threads) {
        writer.join();
    }
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        impl_->callback_stop_requested = true;
    }
    impl_->cv.notify_all();
    if (impl_->callback_thread.joinable()) {
        impl_->callback_thread.join();
    }
    std::lock_guard<std::mutex> lock(impl_->mutex);
    impl_->running = false;
}

}  // namespace mooncake
