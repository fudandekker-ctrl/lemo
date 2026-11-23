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
#pragma once
#include "cspark/rdd/accumulator.hpp"
#include "cspark/rdd/internal_accumulator.hpp"
#include "cspark/rdd/shuffle_metrics.hpp"
#include <functional>
#include <shared_mutex>
#include <utility>
namespace cspark::storage { class BlockId; class BlockStatus; }
namespace cspark::executor {
enum class DataReadMethod { Memory, Disk, Hadoop, Network };
enum class DataWriteMethod { Hadoop };
class TaskMetrics;
class TempShuffleReadMetrics final : public shuffle::ShuffleReadMetricsReporter {
public:
    int64_t remote_blocks_fetched() const { return source_long(remote_blocks_fetched_.load()); }
    void inc_remote_blocks_fetched(int64_t value) override { remote_blocks_fetched_.fetch_add(uint64_t(value)); }
    int64_t local_blocks_fetched() const { return source_long(local_blocks_fetched_.load()); }
    void inc_local_blocks_fetched(int64_t value) override { local_blocks_fetched_.fetch_add(uint64_t(value)); }
    int64_t remote_bytes_read() const { return source_long(remote_bytes_read_.load()); }
    void inc_remote_bytes_read(int64_t value) override { remote_bytes_read_.fetch_add(uint64_t(value)); }
    int64_t remote_bytes_read_to_disk() const { return source_long(remote_bytes_read_to_disk_.load()); }
    void inc_remote_bytes_read_to_disk(int64_t value) override { remote_bytes_read_to_disk_.fetch_add(uint64_t(value)); }
    int64_t local_bytes_read() const { return source_long(local_bytes_read_.load()); }
    void inc_local_bytes_read(int64_t value) override { local_bytes_read_.fetch_add(uint64_t(value)); }
    int64_t fetch_wait_time() const { return source_long(fetch_wait_time_.load()); }
    void inc_fetch_wait_time(int64_t value) override { fetch_wait_time_.fetch_add(uint64_t(value)); }
    int64_t records_read() const { return source_long(records_read_.load()); }
    void inc_records_read(int64_t value) override { records_read_.fetch_add(uint64_t(value)); }
    int64_t corrupt_merged_block_chunks() const { return source_long(corrupt_merged_block_chunks_.load()); }
    void inc_corrupt_merged_block_chunks(int64_t value) override { corrupt_merged_block_chunks_.fetch_add(uint64_t(value)); }
    int64_t merged_fetch_fallback_count() const { return source_long(merged_fetch_fallback_count_.load()); }
    void inc_merged_fetch_fallback_count(int64_t value) override { merged_fetch_fallback_count_.fetch_add(uint64_t(value)); }
    int64_t remote_merged_blocks_fetched() const { return source_long(remote_merged_blocks_fetched_.load()); }
    void inc_remote_merged_blocks_fetched(int64_t value) override { remote_merged_blocks_fetched_.fetch_add(uint64_t(value)); }
    int64_t local_merged_blocks_fetched() const { return source_long(local_merged_blocks_fetched_.load()); }
    void inc_local_merged_blocks_fetched(int64_t value) override { local_merged_blocks_fetched_.fetch_add(uint64_t(value)); }
    int64_t remote_merged_chunks_fetched() const { return source_long(remote_merged_chunks_fetched_.load()); }
    void inc_remote_merged_chunks_fetched(int64_t value) override { remote_merged_chunks_fetched_.fetch_add(uint64_t(value)); }
    int64_t local_merged_chunks_fetched() const { return source_long(local_merged_chunks_fetched_.load()); }
    void inc_local_merged_chunks_fetched(int64_t value) override { local_merged_chunks_fetched_.fetch_add(uint64_t(value)); }
    int64_t remote_merged_bytes_read() const { return source_long(remote_merged_bytes_read_.load()); }
    void inc_remote_merged_bytes_read(int64_t value) override { remote_merged_bytes_read_.fetch_add(uint64_t(value)); }
    int64_t local_merged_bytes_read() const { return source_long(local_merged_bytes_read_.load()); }
    void inc_local_merged_bytes_read(int64_t value) override { local_merged_bytes_read_.fetch_add(uint64_t(value)); }
    int64_t remote_reqs_duration() const { return source_long(remote_reqs_duration_.load()); }
    void inc_remote_reqs_duration(int64_t value) override { remote_reqs_duration_.fetch_add(uint64_t(value)); }
    int64_t remote_merged_reqs_duration() const { return source_long(remote_merged_reqs_duration_.load()); }
    void inc_remote_merged_reqs_duration(int64_t value) override { remote_merged_reqs_duration_.fetch_add(uint64_t(value)); }
private:
    static int64_t source_long(uint64_t);
    std::atomic<uint64_t> remote_blocks_fetched_{0};
    std::atomic<uint64_t> local_blocks_fetched_{0};
    std::atomic<uint64_t> remote_bytes_read_{0};
    std::atomic<uint64_t> remote_bytes_read_to_disk_{0};
    std::atomic<uint64_t> local_bytes_read_{0};
    std::atomic<uint64_t> fetch_wait_time_{0};
    std::atomic<uint64_t> records_read_{0};
    std::atomic<uint64_t> corrupt_merged_block_chunks_{0};
    std::atomic<uint64_t> merged_fetch_fallback_count_{0};
    std::atomic<uint64_t> remote_merged_blocks_fetched_{0};
    std::atomic<uint64_t> local_merged_blocks_fetched_{0};
    std::atomic<uint64_t> remote_merged_chunks_fetched_{0};
    std::atomic<uint64_t> local_merged_chunks_fetched_{0};
    std::atomic<uint64_t> remote_merged_bytes_read_{0};
    std::atomic<uint64_t> local_merged_bytes_read_{0};
    std::atomic<uint64_t> remote_reqs_duration_{0};
    std::atomic<uint64_t> remote_merged_reqs_duration_{0};
};
class InputMetrics {
public:
    int64_t bytes_read() const { return bytes_read_->sum(); }
    int64_t records_read() const { return records_read_->sum(); }
    void inc_bytes_read(int64_t value) { bytes_read_->add(value); }
    void set_bytes_read(int64_t value) { bytes_read_->set_value(value); }
    void inc_records_read(int64_t value) { records_read_->add(value); }
    void set_records_read(int64_t value) { records_read_->set_value(value); }
private:
    friend class TaskMetrics;
    const std::shared_ptr<util::LongAccumulator> bytes_read_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> records_read_=std::make_shared<util::LongAccumulator>();
};
class OutputMetrics {
public:
    int64_t bytes_written() const { return bytes_written_->sum(); }
    int64_t records_written() const { return records_written_->sum(); }
    void set_bytes_written(int64_t value) { bytes_written_->set_value(value); }
    void set_records_written(int64_t value) { records_written_->set_value(value); }
private:
    friend class TaskMetrics;
    const std::shared_ptr<util::LongAccumulator> bytes_written_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> records_written_=std::make_shared<util::LongAccumulator>();
};
class ShuffleReadMetrics {
public:
    int64_t remote_blocks_fetched() const { return remote_blocks_fetched_->sum(); }
    int64_t local_blocks_fetched() const { return local_blocks_fetched_->sum(); }
    int64_t remote_bytes_read() const { return remote_bytes_read_->sum(); }
    int64_t remote_bytes_read_to_disk() const { return remote_bytes_read_to_disk_->sum(); }
    int64_t local_bytes_read() const { return local_bytes_read_->sum(); }
    int64_t fetch_wait_time() const { return fetch_wait_time_->sum(); }
    int64_t records_read() const { return records_read_->sum(); }
    int64_t corrupt_merged_block_chunks() const { return corrupt_merged_block_chunks_->sum(); }
    int64_t merged_fetch_fallback_count() const { return merged_fetch_fallback_count_->sum(); }
    int64_t remote_merged_blocks_fetched() const { return remote_merged_blocks_fetched_->sum(); }
    int64_t local_merged_blocks_fetched() const { return local_merged_blocks_fetched_->sum(); }
    int64_t remote_merged_chunks_fetched() const { return remote_merged_chunks_fetched_->sum(); }
    int64_t local_merged_chunks_fetched() const { return local_merged_chunks_fetched_->sum(); }
    int64_t remote_merged_bytes_read() const { return remote_merged_bytes_read_->sum(); }
    int64_t local_merged_bytes_read() const { return local_merged_bytes_read_->sum(); }
    int64_t remote_reqs_duration() const { return remote_reqs_duration_->sum(); }
    int64_t remote_merged_reqs_duration() const { return remote_merged_reqs_duration_->sum(); }
    void inc_remote_blocks_fetched(int64_t value) { remote_blocks_fetched_->add(value); }
    void set_remote_blocks_fetched(int32_t value) { remote_blocks_fetched_->set_value(value); }
    void inc_local_blocks_fetched(int64_t value) { local_blocks_fetched_->add(value); }
    void set_local_blocks_fetched(int32_t value) { local_blocks_fetched_->set_value(value); }
    void inc_remote_bytes_read(int64_t value) { remote_bytes_read_->add(value); }
    void set_remote_bytes_read(int64_t value) { remote_bytes_read_->set_value(value); }
    void inc_remote_bytes_read_to_disk(int64_t value) { remote_bytes_read_to_disk_->add(value); }
    void set_remote_bytes_read_to_disk(int64_t value) { remote_bytes_read_to_disk_->set_value(value); }
    void inc_local_bytes_read(int64_t value) { local_bytes_read_->add(value); }
    void set_local_bytes_read(int64_t value) { local_bytes_read_->set_value(value); }
    void inc_fetch_wait_time(int64_t value) { fetch_wait_time_->add(value); }
    void set_fetch_wait_time(int64_t value) { fetch_wait_time_->set_value(value); }
    void inc_records_read(int64_t value) { records_read_->add(value); }
    void set_records_read(int64_t value) { records_read_->set_value(value); }
    void inc_corrupt_merged_block_chunks(int64_t value) { corrupt_merged_block_chunks_->add(value); }
    void set_corrupt_merged_block_chunks(int64_t value) { corrupt_merged_block_chunks_->set_value(value); }
    void inc_merged_fetch_fallback_count(int64_t value) { merged_fetch_fallback_count_->add(value); }
    void set_merged_fetch_fallback_count(int64_t value) { merged_fetch_fallback_count_->set_value(value); }
    void inc_remote_merged_blocks_fetched(int64_t value) { remote_merged_blocks_fetched_->add(value); }
    void set_remote_merged_blocks_fetched(int64_t value) { remote_merged_blocks_fetched_->set_value(value); }
    void inc_local_merged_blocks_fetched(int64_t value) { local_merged_blocks_fetched_->add(value); }
    void set_local_merged_blocks_fetched(int64_t value) { local_merged_blocks_fetched_->set_value(value); }
    void inc_remote_merged_chunks_fetched(int64_t value) { remote_merged_chunks_fetched_->add(value); }
    void set_remote_merged_chunks_fetched(int64_t value) { remote_merged_chunks_fetched_->set_value(value); }
    void inc_local_merged_chunks_fetched(int64_t value) { local_merged_chunks_fetched_->add(value); }
    void set_local_merged_chunks_fetched(int64_t value) { local_merged_chunks_fetched_->set_value(value); }
    void inc_remote_merged_bytes_read(int64_t value) { remote_merged_bytes_read_->add(value); }
    void set_remote_merged_bytes_read(int64_t value) { remote_merged_bytes_read_->set_value(value); }
    void inc_local_merged_bytes_read(int64_t value) { local_merged_bytes_read_->add(value); }
    void set_local_merged_bytes_read(int64_t value) { local_merged_bytes_read_->set_value(value); }
    void inc_remote_reqs_duration(int64_t value) { remote_reqs_duration_->add(value); }
    void set_remote_reqs_duration(int64_t value) { remote_reqs_duration_->set_value(value); }
    void inc_remote_merged_reqs_duration(int64_t value) { remote_merged_reqs_duration_->add(value); }
    void set_remote_merged_reqs_duration(int64_t value) { remote_merged_reqs_duration_->set_value(value); }
    int64_t total_bytes_read() const;
    int64_t total_blocks_fetched() const;
    void set_merge_values(const std::vector<std::shared_ptr<TempShuffleReadMetrics>> &);
private:
    friend class TaskMetrics;
    const std::shared_ptr<util::LongAccumulator> remote_blocks_fetched_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> local_blocks_fetched_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> remote_bytes_read_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> remote_bytes_read_to_disk_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> local_bytes_read_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> fetch_wait_time_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> records_read_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> corrupt_merged_block_chunks_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> merged_fetch_fallback_count_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> remote_merged_blocks_fetched_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> local_merged_blocks_fetched_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> remote_merged_chunks_fetched_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> local_merged_chunks_fetched_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> remote_merged_bytes_read_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> local_merged_bytes_read_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> remote_reqs_duration_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> remote_merged_reqs_duration_=std::make_shared<util::LongAccumulator>();
};
class ShuffleWriteMetrics : public shuffle::ShuffleWriteMetricsReporter {
public:
    int64_t bytes_written() const { return bytes_written_->sum(); }
    int64_t records_written() const { return records_written_->sum(); }
    int64_t write_time() const { return write_time_->sum(); }
    void inc_bytes_written(int64_t value) override { bytes_written_->add(value); }
    void inc_records_written(int64_t value) override { records_written_->add(value); }
    void inc_write_time(int64_t value) override { write_time_->add(value); }
    void dec_bytes_written(int64_t) override;
    void dec_records_written(int64_t) override;
private:
    friend class TaskMetrics;
    const std::shared_ptr<util::LongAccumulator> bytes_written_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> records_written_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> write_time_=std::make_shared<util::LongAccumulator>();
};
class TaskMetrics {
public:
    using Accumulators=std::vector<util::AccumulatorV2Node::Ptr>;
    using NamedAccumulators=std::vector<std::pair<std::string,util::AccumulatorV2Node::Ptr>>;
    using UpdatedBlockStatus=std::pair<std::shared_ptr<const storage::BlockId>,std::shared_ptr<const storage::BlockStatus>>;
    using UpdatedBlockStatuses=std::vector<UpdatedBlockStatus>;
    // The source IS_TESTING system-property presence is injected by the native
    // runtime adapter; no process-global environment or fake metrics provider.
    explicit TaskMetrics(bool include_test_accumulator=false);
    const std::shared_ptr<InputMetrics> input_metrics=std::make_shared<InputMetrics>();
    const std::shared_ptr<OutputMetrics> output_metrics=std::make_shared<OutputMetrics>();
    const std::shared_ptr<ShuffleReadMetrics> shuffle_read_metrics=std::make_shared<ShuffleReadMetrics>();
    const std::shared_ptr<ShuffleWriteMetrics> shuffle_write_metrics=std::make_shared<ShuffleWriteMetrics>();
    const std::shared_ptr<util::LongAccumulator> test_accum;
    int64_t executor_deserialize_time() const { return executor_deserialize_time_->sum(); }
    int64_t executor_deserialize_cpu_time() const { return executor_deserialize_cpu_time_->sum(); }
    int64_t executor_run_time() const { return executor_run_time_->sum(); }
    int64_t executor_cpu_time() const { return executor_cpu_time_->sum(); }
    int64_t result_size() const { return result_size_->sum(); }
    int64_t jvm_gc_time() const { return jvm_gc_time_->sum(); }
    int64_t result_serialization_time() const { return result_serialization_time_->sum(); }
    int64_t memory_bytes_spilled() const { return memory_bytes_spilled_->sum(); }
    int64_t disk_bytes_spilled() const { return disk_bytes_spilled_->sum(); }
    int64_t peak_execution_memory() const { return peak_execution_memory_->sum(); }
    int64_t peak_on_heap_execution_memory() const { return peak_on_heap_execution_memory_->sum(); }
    int64_t peak_off_heap_execution_memory() const { return peak_off_heap_execution_memory_->sum(); }
    void set_executor_deserialize_time(int64_t value) { executor_deserialize_time_->set_value(value); }
    void set_executor_deserialize_cpu_time(int64_t value) { executor_deserialize_cpu_time_->set_value(value); }
    void set_executor_run_time(int64_t value) { executor_run_time_->set_value(value); }
    void set_executor_cpu_time(int64_t value) { executor_cpu_time_->set_value(value); }
    void set_result_size(int64_t value) { result_size_->set_value(value); }
    void set_jvm_gc_time(int64_t value) { jvm_gc_time_->set_value(value); }
    void set_result_serialization_time(int64_t value) { result_serialization_time_->set_value(value); }
    void set_peak_execution_memory(int64_t value) { peak_execution_memory_->set_value(value); }
    void set_peak_on_heap_execution_memory(int64_t value) { peak_on_heap_execution_memory_->set_value(value); }
    void set_peak_off_heap_execution_memory(int64_t value) { peak_off_heap_execution_memory_->set_value(value); }
    void inc_memory_bytes_spilled(int64_t value) { memory_bytes_spilled_->add(value); }
    void inc_disk_bytes_spilled(int64_t value) { disk_bytes_spilled_->add(value); }
    void inc_peak_execution_memory(int64_t value) { peak_execution_memory_->add(value); }
    UpdatedBlockStatuses updated_block_statuses() const { return updated_block_statuses_->value(); }
    void inc_updated_block_statuses(UpdatedBlockStatus value) { updated_block_statuses_->add(std::move(value)); }
    void set_updated_block_statuses(UpdatedBlockStatuses value) { updated_block_statuses_->set_value(std::move(value)); }
    std::shared_ptr<TempShuffleReadMetrics> create_temp_shuffle_read_metrics();
    void merge_shuffle_read_metrics();
    const NamedAccumulators &name_to_accums() const;
    Accumulators internal_accums() const;
    void register_with_context(SparkContext &);
    void register_accumulator(util::AccumulatorV2Node::Ptr);
    Accumulators accumulators() const;
    Accumulators non_zero_internal_accums() const;
    template<class F> auto with_external_accums(F &&operation) const {
        ExternalReadGuard guard(*this);
        // Source callback is read-only and must finish eagerly within the lock.
        return std::invoke(std::forward<F>(operation),std::as_const(external_accums_));
    }
    static std::shared_ptr<TaskMetrics> empty(bool include_test_accumulator=false);
    static std::shared_ptr<TaskMetrics> registered(bool include_test_accumulator=false);
    static std::shared_ptr<TaskMetrics> from_accumulator_infos(const std::vector<scheduler::AccumulableInfo> &,bool include_test_accumulator=false);
    static std::shared_ptr<TaskMetrics> from_accumulators(const Accumulators &,bool include_test_accumulator=false);
private:
    class ExternalReadGuard {
    public:
        explicit ExternalReadGuard(const TaskMetrics &owner);
        ~ExternalReadGuard();
        ExternalReadGuard(const ExternalReadGuard &)=delete;
    private:
        const TaskMetrics &owner_;
    };
    util::AccumulatorV2Node::Ptr find_accumulator(const std::string &) const;
    mutable std::once_flag names_once_;
    mutable NamedAccumulators name_to_accums_;
    mutable std::shared_mutex external_lock_;
    Accumulators external_accums_;
    std::mutex temporary_lock_;
    std::vector<std::shared_ptr<TempShuffleReadMetrics>> temp_shuffle_read_metrics_;
    const std::shared_ptr<util::LongAccumulator> executor_deserialize_time_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> executor_deserialize_cpu_time_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> executor_run_time_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> executor_cpu_time_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> result_size_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> jvm_gc_time_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> result_serialization_time_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> memory_bytes_spilled_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> disk_bytes_spilled_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> peak_execution_memory_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> peak_on_heap_execution_memory_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::LongAccumulator> peak_off_heap_execution_memory_=std::make_shared<util::LongAccumulator>();
    const std::shared_ptr<util::CollectionAccumulator<UpdatedBlockStatus>> updated_block_statuses_=std::make_shared<util::CollectionAccumulator<UpdatedBlockStatus>>();
};
}
