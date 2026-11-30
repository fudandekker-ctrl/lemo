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
// Apache Spark 4.0.1 debug/package.scala:210-230, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/rdd/accumulator.hpp"
#include <memory>
#include <mutex>
#include <unordered_set>

namespace lemo::execution::debug {
namespace detail {
// Native adapter for the source synchronized java.util.Set reference. The
// recursive monitor matches Java synchronized-method reentrancy. value()
// below returns this same mutable object, never a snapshot. This is metric
// state outside the planning heap, not a qualified native PP field or codec.
// T must supply the source domain's native equality/hash; nullable domains use
// an explicit nullable T. Iteration order is unspecified, as for HashSet.
template<class T> class SynchronizedSet final {
public:
    using Values = std::unordered_set<T>;
    bool is_empty() const { std::lock_guard<std::recursive_mutex> guard(mutex_); return values_.empty(); }
    size_t size() const { std::lock_guard<std::recursive_mutex> guard(mutex_); return values_.size(); }
    bool contains(const T &value) const { std::lock_guard<std::recursive_mutex> guard(mutex_); return values_.count(value) != 0; }
    bool add(T value) { std::lock_guard<std::recursive_mutex> guard(mutex_); return values_.insert(std::move(value)).second; }
    bool remove(const T &value) { std::lock_guard<std::recursive_mutex> guard(mutex_); return values_.erase(value) != 0; }
    void clear() { std::lock_guard<std::recursive_mutex> guard(mutex_); values_.clear(); }
    void add_all(const Values &values) { std::lock_guard<std::recursive_mutex> guard(mutex_); values_.insert(values.begin(), values.end()); }
    // Snapshot is only an explicit iteration adapter for copy/merge and driver
    // observation. It does not replace or detach the public live value object.
    Values snapshot() const { std::lock_guard<std::recursive_mutex> guard(mutex_); return values_; }
private:
    mutable std::recursive_mutex mutex_;
    Values values_;
};
}
template<class T> class SetAccumulator : public util::AccumulatorV2<T, std::shared_ptr<detail::SynchronizedSet<T>>> {
    using Base = util::AccumulatorV2<T, std::shared_ptr<detail::SynchronizedSet<T>>>;
public:
    using Set = detail::SynchronizedSet<T>;
    using Value = std::shared_ptr<Set>;
    SetAccumulator() : set_(std::make_shared<Set>()) {}
    bool is_zero() const override { return set_->is_empty(); }
    typename Base::Ptr copy() const override {
        auto result = std::make_shared<SetAccumulator<T>>();
        result->set_->add_all(set_->snapshot());
        return result;
    }
    void reset() override { set_->clear(); }
    void add(T value) override { set_->add(std::move(value)); }
    void merge(const Base &other) override {
        // Source merges other.value, including another compatible accumulator
        // subclass. Do not impose CollectionAccumulator's concrete-type check.
        auto value = other.value();
        if (!value) throw std::logic_error("SetAccumulator merge requires a non-null set value");
        set_->add_all(value->snapshot());
    }
    Value value() const override { return set_; }
private:
    const Value set_;
};
} // namespace lemo::execution::debug
