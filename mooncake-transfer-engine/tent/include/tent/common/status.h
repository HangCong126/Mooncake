// Copyright 2025 KVCache.AI
//
// Licensed under the Apache License, Version 2.0 (the "License");
// you may not use this file except in compliance with the License.
// You may obtain a copy of the License at
//
//     http://www.apache.org/licenses/LICENSE-2.0
//
// Unless required by applicable law or agreed to in writing, software
// distributed under the License is distributed on an "AS IS" BASIS,
// WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
// See the License for the specific language governing permissions and
// limitations under the License.
//
// Compatibility wrapper: the Status type now lives in the shared
// ub_reliability module (ub-reliability/include/ub_reliability/status.h) so the
// portable pooled core and the reusable pool targets no longer depend on
// tent_common. TENT keeps its historical include path, helpers and the
// mooncake::tent::Status alias declared there.

#ifndef TENT_STATUS_H
#define TENT_STATUS_H

#include <string>
#include <utility>

#include "ub_reliability/status.h"

#ifdef USE_CUDA
#include <glog/logging.h>

#define CHECK_CUDA(call)                                                      \
    do {                                                                      \
        auto err = call;                                                      \
        if (err != cudaSuccess) {                                             \
            auto _msg = std::string(#call) + ": " + cudaGetErrorString(err) + \
                        LOC_MARK;                                             \
            LOG(ERROR) << "CUDA error: " << _msg;                             \
            return Status::InternalError(std::move(_msg));                    \
        }                                                                     \
    } while (0)

#define CHECK_CU(call)                                       \
    do {                                                     \
        auto err = call;                                     \
        if (err != CUDA_SUCCESS) {                           \
            auto _msg = std::string(#call) + ": cuResult " + \
                        std::to_string(err) + LOC_MARK;      \
            LOG(ERROR) << "CUDA driver error: " << _msg;     \
            return Status::InternalError(std::move(_msg));   \
        }                                                    \
    } while (0)
#endif

#ifdef USE_HIP
#define CHECK_HIP(call)                                                      \
    do {                                                                     \
        auto err = call;                                                     \
        if (err != hipSuccess)                                               \
            return Status::InternalError(std::string(#call) + ": " +         \
                                         hipGetErrorString(err) + LOC_MARK); \
    } while (0)
#endif

#if defined(USE_ASCEND) || defined(USE_ASCEND_DIRECT) || defined(USE_MEMFABRIC)
#define CHECK_ASCEND(call)                                                \
    do {                                                                  \
        aclError err = call;                                              \
        if (err != ACL_SUCCESS)                                           \
            return Status::InternalError(std::string(#call) + " ret : " + \
                                         std::to_string(err) + LOC_MARK); \
    } while (0)
#endif

#endif  // TENT_STATUS_H
