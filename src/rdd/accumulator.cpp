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
#include "cspark/rdd/accumulator.hpp"
#include "cspark/rdd/internal_accumulator.hpp"
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/shuffle_services.hpp"
#include "cspark/rdd/task_context.hpp"
#include <limits>
#include <mutex>
#include <unordered_map>
namespace cspark::util {
namespace {
std::mutex originals_lock;
std::unordered_map<int64_t, std::weak_ptr<AccumulatorV2Node>> originals;
std::atomic<uint64_t> next_id{0};
constexpr const char *metrics_prefix = InternalAccumulator::metrics_prefix;
int64_t source_long(uint64_t value) {
    if (value <= uint64_t(std::numeric_limits<int64_t>::max())) return int64_t(value);
    return -int64_t(~value)-1;
}
bool internal_name(const std::optional<std::string> &name) {
    return name && name->compare(0, std::char_traits<char>::length(metrics_prefix), metrics_prefix)==0;
}
}
const AccumulatorMetadata &AccumulatorV2Node::require_metadata() const {
    if (!metadata_) throw std::logic_error("The metadata of this accumulator has not been assigned yet.");
    return *metadata_;
}
void AccumulatorV2Node::register_accumulator(SparkContext &context, std::optional<std::string> name, bool count_failed) {
    if (metadata_) throw std::logic_error("Cannot register an Accumulator twice.");
    auto self=shared_from_this();
    metadata_=AccumulatorMetadata{AccumulatorContext::new_id(),std::move(name),count_failed};
    AccumulatorContext::register_accumulator(self);
    if (auto cleaner=context.cleaner()) cleaner->register_accumulator_for_cleanup(self);
}
bool AccumulatorV2Node::is_registered() const { return metadata_ && bool(AccumulatorContext::get(metadata_->id)); }
int64_t AccumulatorV2Node::id() const { return require_metadata().id; }
std::optional<std::string> AccumulatorV2Node::name() const {
    const auto &data=require_metadata();
    if (data.name || !at_driver_side_) return data.name;
    auto original=AccumulatorContext::get(data.id);
    return original && original->metadata_ ? original->metadata_->name : std::nullopt;
}
bool AccumulatorV2Node::count_failed_values() const { return require_metadata().count_failed_values; }
scheduler::AccumulableInfo AccumulatorV2Node::to_info(std::optional<std::any> update, std::optional<std::any> value) const {
    return {id(),name(),std::move(update),std::move(value),internal_name(name()),count_failed_values(),{}};
}
scheduler::AccumulableInfo AccumulatorV2Node::to_info_update() const {
    return {id(),name(),value_any(),{},internal_name(name()),count_failed_values(),{}};
}
AccumulatorV2Node::Ptr AccumulatorV2Node::copy_and_reset_node() const { auto result=copy_node(); if (!result) throw std::logic_error("Accumulator copy returned null"); result->reset(); return result; }
AccumulatorV2Node::Ptr AccumulatorV2Node::write_replace() {
    if (!at_driver_side_) return with_buffer_serialized();
    if (!is_registered()) throw std::logic_error("Accumulator must be registered before send to executor");
    auto result=copy_and_reset_node();
    if (!result) throw std::logic_error("Accumulator copyAndReset returned null");
    if (!result->is_zero()) throw std::logic_error("copyAndReset must return a zero value copy");
    auto data=require_metadata();
    if (internal_name(name())) data.name.reset();
    result->set_metadata(std::move(data));
    return result;
}
void AccumulatorV2Node::read_object() {
    if (at_driver_side_) {
        at_driver_side_=false;
        if (auto *context=TaskContext::get()) context->register_accumulator(shared_from_this());
    } else at_driver_side_=true;
}
int64_t AccumulatorContext::new_id() { return source_long(next_id.fetch_add(1)); }
size_t AccumulatorContext::num_accums() { std::lock_guard<std::mutex> lock(originals_lock); return originals.size(); }
void AccumulatorContext::register_accumulator(const AccumulatorV2Node::Ptr &value) {
    if (!value) throw std::invalid_argument("null accumulator original");
    const auto id=value->id();
    std::lock_guard<std::mutex> lock(originals_lock); originals.emplace(id,value);
}
void AccumulatorContext::remove(int64_t id) { std::lock_guard<std::mutex> lock(originals_lock); originals.erase(id); }
AccumulatorV2Node::Ptr AccumulatorContext::get(int64_t id) {
    std::lock_guard<std::mutex> lock(originals_lock);
    const auto it=originals.find(id); return it==originals.end()?AccumulatorV2Node::Ptr{}:it->second.lock();
}
void AccumulatorContext::clear() { std::lock_guard<std::mutex> lock(originals_lock); originals.clear(); }
bool LongAccumulator::is_zero() const { return sum_.load()==0 && count_.load()==0; }
LongAccumulator::Ptr LongAccumulator::copy() const {
    auto result=std::make_shared<LongAccumulator>(); result->sum_=sum_.load(); result->count_=count_.load(); return result;
}
void LongAccumulator::reset() { sum_=0; count_=0; }
void LongAccumulator::add(int64_t value) { sum_.fetch_add(uint64_t(value)); count_.fetch_add(1); }
void LongAccumulator::merge(const AccumulatorV2<int64_t,int64_t> &other) {
    const auto *value=dynamic_cast<const LongAccumulator *>(&other);
    if (!value) throw std::invalid_argument("Cannot merge LongAccumulator with a different accumulator class");
    sum_.fetch_add(value->sum_.load()); count_.fetch_add(value->count_.load());
}
int64_t LongAccumulator::count() const { return source_long(count_.load()); }
int64_t LongAccumulator::sum() const { return source_long(sum_.load()); }
double LongAccumulator::avg() const { return double(sum())/double(count()); }
void LongAccumulator::set_value(int64_t value) { sum_=uint64_t(value); }
}
