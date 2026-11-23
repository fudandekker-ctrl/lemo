/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include <atomic>
#include <functional>
#include <memory>
#include <stdexcept>

namespace cspark::catalyst {
// BestEffortLazyVal.scala: compute can run concurrently, failures are retried,
// and all successful readers observe the single published object. No lock is
// held across compute (C++17 shared_ptr atomics may themselves use short locks).
template<class T> class BestEffortLazyVal {
public:
    using Ptr = std::shared_ptr<const T>;
    using Compute = std::function<Ptr()>;
    explicit BestEffortLazyVal(Compute compute) : compute_(std::make_shared<const Compute>(std::move(compute))) {}
    Ptr get() const {
        auto value = std::atomic_load(&cached_);
        if (value) return value;
        auto function = std::atomic_load(&compute_);
        if (function) {
            auto next = (*function)();
            if (!next) throw std::logic_error("BestEffortLazyVal compute cannot return null");
            Ptr expected;
            std::atomic_compare_exchange_strong(&cached_, &expected, next);
            std::atomic_store(&compute_, std::shared_ptr<const Compute>{});
        }
        return std::atomic_load(&cached_);
    }
private:
    mutable Ptr cached_;
    mutable std::shared_ptr<const Compute> compute_;
};
// The transient variant retains its compute definition. Restored C++ nodes
// reconstruct this member through their constructor, never copy cached state.
template<class T> class TransientBestEffortLazyVal {
public:
    using Ptr = std::shared_ptr<const T>;
    using Compute = std::function<Ptr()>;
    explicit TransientBestEffortLazyVal(Compute compute) : compute_(std::move(compute)) {}
    Ptr get() const {
        auto value = std::atomic_load(&cached_);
        if (value) return value;
        auto next = compute_();
        if (!next) throw std::logic_error("TransientBestEffortLazyVal compute cannot return null");
        Ptr expected;
        std::atomic_compare_exchange_strong(&cached_, &expected, next);
        return std::atomic_load(&cached_);
    }
private:
    const Compute compute_;
    mutable Ptr cached_;
};
} // namespace cspark::catalyst
