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
// C++ adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Source: core/src/main/scala/org/apache/spark/executor/{InputMetrics,OutputMetrics,ShuffleReadMetrics,ShuffleWriteMetrics,TaskMetrics}.scala
#include "lemo/rdd/task_metrics.hpp"
#include <limits>
#include <unordered_map>
namespace lemo::executor {
namespace {
int64_t source_long(uint64_t value) {
    return value<=uint64_t(std::numeric_limits<int64_t>::max())?int64_t(value):-int64_t(~value)-1;
}
// Java read locks are reentrant. Only the outer read acquires the native
// shared_mutex; the source callback forbids writes/read-to-write upgrades.
thread_local std::unordered_map<const TaskMetrics *,size_t> external_read_depth;
}
int64_t TempShuffleReadMetrics::source_long(uint64_t value) { return executor::source_long(value); }
void ShuffleWriteMetrics::dec_bytes_written(int64_t value) { bytes_written_->set_value(source_long(uint64_t(bytes_written())-uint64_t(value))); }
void ShuffleWriteMetrics::dec_records_written(int64_t value) { records_written_->set_value(source_long(uint64_t(records_written())-uint64_t(value))); }
int64_t ShuffleReadMetrics::total_bytes_read() const { return source_long(uint64_t(remote_bytes_read())+uint64_t(local_bytes_read())); }
int64_t ShuffleReadMetrics::total_blocks_fetched() const { return source_long(uint64_t(remote_blocks_fetched())+uint64_t(local_blocks_fetched())); }
void ShuffleReadMetrics::set_merge_values(const std::vector<std::shared_ptr<TempShuffleReadMetrics>> &metrics) {
    remote_blocks_fetched_->set_value(0);
    local_blocks_fetched_->set_value(0);
    remote_bytes_read_->set_value(0);
    remote_bytes_read_to_disk_->set_value(0);
    local_bytes_read_->set_value(0);
    fetch_wait_time_->set_value(0);
    records_read_->set_value(0);
    corrupt_merged_block_chunks_->set_value(0);
    merged_fetch_fallback_count_->set_value(0);
    remote_merged_blocks_fetched_->set_value(0);
    local_merged_blocks_fetched_->set_value(0);
    remote_merged_chunks_fetched_->set_value(0);
    local_merged_chunks_fetched_->set_value(0);
    remote_merged_bytes_read_->set_value(0);
    local_merged_bytes_read_->set_value(0);
    remote_reqs_duration_->set_value(0);
    remote_merged_reqs_duration_->set_value(0);
    for (const auto &metric:metrics) {
        if (!metric) throw std::invalid_argument("null temporary shuffle metrics");
        remote_blocks_fetched_->add(metric->remote_blocks_fetched());
        local_blocks_fetched_->add(metric->local_blocks_fetched());
        remote_bytes_read_->add(metric->remote_bytes_read());
        remote_bytes_read_to_disk_->add(metric->remote_bytes_read_to_disk());
        local_bytes_read_->add(metric->local_bytes_read());
        fetch_wait_time_->add(metric->fetch_wait_time());
        records_read_->add(metric->records_read());
        corrupt_merged_block_chunks_->add(metric->corrupt_merged_block_chunks());
        merged_fetch_fallback_count_->add(metric->merged_fetch_fallback_count());
        remote_merged_blocks_fetched_->add(metric->remote_merged_blocks_fetched());
        local_merged_blocks_fetched_->add(metric->local_merged_blocks_fetched());
        remote_merged_chunks_fetched_->add(metric->remote_merged_chunks_fetched());
        local_merged_chunks_fetched_->add(metric->local_merged_chunks_fetched());
        remote_merged_bytes_read_->add(metric->remote_merged_bytes_read());
        local_merged_bytes_read_->add(metric->local_merged_bytes_read());
        remote_reqs_duration_->add(metric->remote_reqs_duration());
        remote_merged_reqs_duration_->add(metric->remote_merged_reqs_duration());
    }
}
TaskMetrics::TaskMetrics(bool testing) : test_accum(testing?std::make_shared<util::LongAccumulator>():nullptr) {}
const TaskMetrics::NamedAccumulators &TaskMetrics::name_to_accums() const {
    std::call_once(names_once_,[this] {
        NamedAccumulators values{
            {InternalAccumulator::executor_deserialize_time,executor_deserialize_time_},
            {InternalAccumulator::executor_deserialize_cpu_time,executor_deserialize_cpu_time_},
            {InternalAccumulator::executor_run_time,executor_run_time_},
            {InternalAccumulator::executor_cpu_time,executor_cpu_time_},
            {InternalAccumulator::result_size,result_size_},
            {InternalAccumulator::jvm_gc_time,jvm_gc_time_},
            {InternalAccumulator::result_serialization_time,result_serialization_time_},
            {InternalAccumulator::memory_bytes_spilled,memory_bytes_spilled_},
            {InternalAccumulator::disk_bytes_spilled,disk_bytes_spilled_},
            {InternalAccumulator::peak_execution_memory,peak_execution_memory_},
            {InternalAccumulator::peak_on_heap_execution_memory,peak_on_heap_execution_memory_},
            {InternalAccumulator::peak_off_heap_execution_memory,peak_off_heap_execution_memory_},
            {InternalAccumulator::updated_block_statuses,updated_block_statuses_},
            {InternalAccumulator::ShuffleRead::remote_blocks_fetched,shuffle_read_metrics->remote_blocks_fetched_},
            {InternalAccumulator::ShuffleRead::local_blocks_fetched,shuffle_read_metrics->local_blocks_fetched_},
            {InternalAccumulator::ShuffleRead::remote_bytes_read,shuffle_read_metrics->remote_bytes_read_},
            {InternalAccumulator::ShuffleRead::remote_bytes_read_to_disk,shuffle_read_metrics->remote_bytes_read_to_disk_},
            {InternalAccumulator::ShuffleRead::local_bytes_read,shuffle_read_metrics->local_bytes_read_},
            {InternalAccumulator::ShuffleRead::fetch_wait_time,shuffle_read_metrics->fetch_wait_time_},
            {InternalAccumulator::ShuffleRead::records_read,shuffle_read_metrics->records_read_},
            {InternalAccumulator::ShuffleRead::corrupt_merged_block_chunks,shuffle_read_metrics->corrupt_merged_block_chunks_},
            {InternalAccumulator::ShuffleRead::merged_fetch_fallback_count,shuffle_read_metrics->merged_fetch_fallback_count_},
            {InternalAccumulator::ShuffleRead::remote_merged_blocks_fetched,shuffle_read_metrics->remote_merged_blocks_fetched_},
            {InternalAccumulator::ShuffleRead::local_merged_blocks_fetched,shuffle_read_metrics->local_merged_blocks_fetched_},
            {InternalAccumulator::ShuffleRead::remote_merged_chunks_fetched,shuffle_read_metrics->remote_merged_chunks_fetched_},
            {InternalAccumulator::ShuffleRead::local_merged_chunks_fetched,shuffle_read_metrics->local_merged_chunks_fetched_},
            {InternalAccumulator::ShuffleRead::remote_merged_bytes_read,shuffle_read_metrics->remote_merged_bytes_read_},
            {InternalAccumulator::ShuffleRead::local_merged_bytes_read,shuffle_read_metrics->local_merged_bytes_read_},
            {InternalAccumulator::ShuffleRead::remote_reqs_duration,shuffle_read_metrics->remote_reqs_duration_},
            {InternalAccumulator::ShuffleRead::remote_merged_reqs_duration,shuffle_read_metrics->remote_merged_reqs_duration_},
            {InternalAccumulator::ShuffleWrite::bytes_written,shuffle_write_metrics->bytes_written_},
            {InternalAccumulator::ShuffleWrite::records_written,shuffle_write_metrics->records_written_},
            {InternalAccumulator::ShuffleWrite::write_time,shuffle_write_metrics->write_time_},
            {InternalAccumulator::Input::bytes_read,input_metrics->bytes_read_},
            {InternalAccumulator::Input::records_read,input_metrics->records_read_},
            {InternalAccumulator::Output::bytes_written,output_metrics->bytes_written_},
            {InternalAccumulator::Output::records_written,output_metrics->records_written_},
        };
        if (test_accum) values.emplace_back(InternalAccumulator::test_accum,test_accum);
        name_to_accums_=std::move(values);
    });
    return name_to_accums_;
}
TaskMetrics::Accumulators TaskMetrics::internal_accums() const {
    const auto &named = name_to_accums();
    Accumulators values;
    values.reserve(named.size());
    for (const auto &entry : named) values.push_back(entry.second);
    return values;
}
util::AccumulatorV2Node::Ptr TaskMetrics::find_accumulator(const std::string &name) const {
    for (const auto &entry:name_to_accums()) if (entry.first==name) return entry.second;
    return {};
}
void TaskMetrics::register_with_context(SparkContext &context) {
    for (const auto &entry:name_to_accums()) entry.second->register_accumulator(context,entry.first,true);
}
std::shared_ptr<TempShuffleReadMetrics> TaskMetrics::create_temp_shuffle_read_metrics() {
    std::lock_guard<std::mutex> guard(temporary_lock_);auto value=std::make_shared<TempShuffleReadMetrics>();temp_shuffle_read_metrics_.push_back(value);return value;
}
void TaskMetrics::merge_shuffle_read_metrics() {
    std::lock_guard<std::mutex> guard(temporary_lock_);if (!temp_shuffle_read_metrics_.empty()) shuffle_read_metrics->set_merge_values(temp_shuffle_read_metrics_);
}
TaskMetrics::ExternalReadGuard::ExternalReadGuard(const TaskMetrics &owner) : owner_(owner) {
    auto [it,inserted]=external_read_depth.try_emplace(&owner,0);
    if (it->second==0) {
        try { owner.external_lock_.lock_shared(); } catch (...) { external_read_depth.erase(it);throw; }
    }
    ++it->second;
    (void)inserted;
}
TaskMetrics::ExternalReadGuard::~ExternalReadGuard() {
    auto it=external_read_depth.find(&owner_);
    if (--it->second==0) { external_read_depth.erase(it);owner_.external_lock_.unlock_shared(); }
}
void TaskMetrics::register_accumulator(util::AccumulatorV2Node::Ptr value) {
    std::unique_lock<std::shared_mutex> guard(external_lock_);external_accums_.push_back(std::move(value));
}
TaskMetrics::Accumulators TaskMetrics::accumulators() const {
    return with_external_accums([this](const Accumulators &external) {
        auto values=internal_accums();values.insert(values.end(),external.begin(),external.end());return values;
    });
}
TaskMetrics::Accumulators TaskMetrics::non_zero_internal_accums() const {
    Accumulators values;
    for (const auto &entry : name_to_accums()) {
        const auto &value = entry.second;
        if (!value->is_zero() || value == result_size_) values.push_back(value);
    }
    return values;
}
std::shared_ptr<TaskMetrics> TaskMetrics::empty(bool testing) {
    auto metrics=std::make_shared<TaskMetrics>(testing);
    for (const auto &entry:metrics->name_to_accums()) entry.second->set_metadata(util::AccumulatorMetadata{util::AccumulatorContext::new_id(),entry.first,true});
    return metrics;
}
std::shared_ptr<TaskMetrics> TaskMetrics::registered(bool testing) {
    auto metrics=empty(testing);for (const auto &value:metrics->internal_accums()) util::AccumulatorContext::register_accumulator(value);return metrics;
}
std::shared_ptr<TaskMetrics> TaskMetrics::from_accumulator_infos(const std::vector<scheduler::AccumulableInfo> &infos,bool testing) {
    auto metrics=std::make_shared<TaskMetrics>(testing);
    for (const auto &info:infos) if (info.name && info.update) {
        if (*info.name==InternalAccumulator::updated_block_statuses) metrics->set_updated_block_statuses(std::any_cast<UpdatedBlockStatuses>(*info.update));
        else if (auto target=metrics->find_accumulator(*info.name)) {
            auto number=std::dynamic_pointer_cast<util::LongAccumulator>(target);
            if (!number) throw std::invalid_argument("internal metric is not a LongAccumulator");
            number->set_value(std::any_cast<int64_t>(*info.update));
        }
    }
    return metrics;
}
std::shared_ptr<TaskMetrics> TaskMetrics::from_accumulators(const Accumulators &values,bool testing) {
    auto metrics=std::make_shared<TaskMetrics>(testing);
    for (const auto &value:values) {
        if (!value) throw std::invalid_argument("null accumulator update");
        auto name=value->name();auto target=name?metrics->find_accumulator(*name):nullptr;
        if (target) { target->set_metadata(value->metadata());target->merge_node(*value); }
        else metrics->external_accums_.push_back(value);
    }
    return metrics;
}
}
