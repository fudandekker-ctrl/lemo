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
// C++ adaptation of Apache Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// Source: core/src/main/scala/org/apache/spark/util/AccumulatorV2.scala
#pragma once
#include "lemo/rdd/accumulable_info.hpp"
#include "lemo/common/task_metrics_state.hpp"
#include <atomic>
#include <memory>
#include <stdexcept>
#include <vector>
#include <mutex>
namespace lemo { class SparkContext; }
namespace lemo::util {
struct AccumulatorMetadata {
    int64_t id;
    std::optional<std::string> name;
    bool count_failed_values;
};
// Erased source AccumulatorV2[_, _], already used by TaskContext. Erasure is for
// runtime metric identities; typed subclasses retain their input/output contract.
class AccumulatorV2Node : public std::enable_shared_from_this<AccumulatorV2Node> {
public:
    using Ptr = std::shared_ptr<AccumulatorV2Node>;
    virtual ~AccumulatorV2Node() = default;
    AccumulatorV2Node() = default;
    AccumulatorV2Node(const AccumulatorV2Node &) = delete;
    AccumulatorV2Node &operator=(const AccumulatorV2Node &) = delete;
    virtual bool exclude_from_heartbeat() const { return false; }
    void register_accumulator(SparkContext &, std::optional<std::string> name = {}, bool count_failed_values = false);
    bool is_registered() const;
    int64_t id() const;
    std::optional<std::string> name() const;
    bool count_failed_values() const;
    std::optional<AccumulatorMetadata> metadata() const { return metadata_; }
    // Source package-private mutable metadata: TaskMetrics and native transport
    // restore the real source identity, without registering a second original.
    void set_metadata(std::optional<AccumulatorMetadata> value) { metadata_ = std::move(value); }
    virtual scheduler::AccumulableInfo to_info(std::optional<std::any> update, std::optional<std::any> value) const;
    virtual scheduler::AccumulableInfo to_info_update() const;
    bool is_at_driver_side() const { return at_driver_side_; }
    virtual bool is_zero() const = 0;
    virtual Ptr copy_node() const = 0;
    virtual Ptr copy_and_reset_node() const;
    virtual void reset() = 0;
    virtual void merge_node(const AccumulatorV2Node &) = 0;
    virtual std::any value_any() const = 0;
    // A native Task pipeline may complete a typed aggregate without a JVM
    // executor object. The real original issues the correctly typed update.
    virtual Ptr native_metric_update(const std::string &, const std::shared_ptr<const NativeMetricsStateData> &) const {
        throw std::logic_error("accumulator does not accept native metric state");
    }

    // Source writeReplace/readObject lifecycle hooks, called around a native
    // codec by its future owner. Neither function encodes/decodes bytes or
    // constitutes cross-instance transport; read_object follows field restore.
    Ptr write_replace();
    void read_object();
protected:
    void mark_native_executor_update() { at_driver_side_ = false; }
    virtual Ptr with_buffer_serialized() { return shared_from_this(); }
private:
    const AccumulatorMetadata &require_metadata() const;
    std::optional<AccumulatorMetadata> metadata_;
    bool at_driver_side_ = true;
};
template<class In, class Out> class AccumulatorV2 : public AccumulatorV2Node {
public:
    using Ptr = std::shared_ptr<AccumulatorV2<In, Out>>;
    virtual Ptr copy() const = 0;
    virtual Ptr copy_and_reset() const { auto result=copy(); if (!result) throw std::logic_error("Accumulator copy returned null"); result->reset(); return result; }
    virtual void add(In) = 0;
    virtual void merge(const AccumulatorV2<In, Out> &) = 0;
    virtual Out value() const = 0;
    AccumulatorV2Node::Ptr copy_node() const final { return copy(); }
    AccumulatorV2Node::Ptr copy_and_reset_node() const final { return copy_and_reset(); }
    void merge_node(const AccumulatorV2Node &other) final {
        const auto *typed = dynamic_cast<const AccumulatorV2<In, Out> *>(&other);
        if (!typed) throw std::invalid_argument("Cannot merge accumulators with different input/output types");
        merge(*typed);
    }
    std::any value_any() const final { return value(); }
};
class AccumulatorContext {
public:
    static int64_t new_id();
    static size_t num_accums();
    static void register_accumulator(const AccumulatorV2Node::Ptr &);
    static void remove(int64_t);
    static AccumulatorV2Node::Ptr get(int64_t);
    // Source testing operation: clears weak slots but does not reset the ID.
    static void clear();
    static constexpr const char *sql_accum_identifier = "sql";
};
class LongAccumulator : public AccumulatorV2<int64_t, int64_t> {
public:
    bool is_zero() const override;
    Ptr copy() const override;
    void reset() override;
    void add(int64_t) override;
    void merge(const AccumulatorV2<int64_t, int64_t> &) override;
    int64_t value() const override { return sum(); }
    int64_t count() const;
    int64_t sum() const;
    double avg() const;
    void set_value(int64_t);
private:
    // Unsigned operations preserve source JVM Long wrap, without C++ UB.
    // Separate atomic reads are not a transactional sum/count snapshot.
    std::atomic<uint64_t> sum_{0};
    std::atomic<uint64_t> count_{0};
};
template<class T> class CollectionAccumulator : public AccumulatorV2<T,std::vector<T>> {
public:
    using Ptr=typename AccumulatorV2<T,std::vector<T>>::Ptr;
    bool is_zero() const override { std::lock_guard<std::recursive_mutex> guard(lock_);return values_.empty(); }
    Ptr copy_and_reset() const override { return std::make_shared<CollectionAccumulator<T>>(); }
    Ptr copy() const override {
        auto result=std::make_shared<CollectionAccumulator<T>>();
        std::lock_guard<std::recursive_mutex> guard(lock_);result->values_=values_;return result;
    }
    void reset() override { std::lock_guard<std::recursive_mutex> guard(lock_);values_.clear(); }
    void add(T value) override { std::lock_guard<std::recursive_mutex> guard(lock_);values_.push_back(std::move(value)); }
    void merge(const AccumulatorV2<T,std::vector<T>> &other) override {
        const auto *value=dynamic_cast<const CollectionAccumulator<T> *>(&other);
        if (!value) throw std::invalid_argument("Cannot merge CollectionAccumulator with a different accumulator class");
        std::lock_guard<std::recursive_mutex> guard(lock_);auto snapshot=value->value();values_.insert(values_.end(),snapshot.begin(),snapshot.end());
    }
    std::vector<T> value() const override { std::lock_guard<std::recursive_mutex> guard(lock_);return values_; }
    void set_value(std::vector<T> values) { std::lock_guard<std::recursive_mutex> guard(lock_);values_=std::move(values); }
private:
    mutable std::recursive_mutex lock_;
    std::vector<T> values_;
};

}
