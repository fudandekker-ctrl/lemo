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
// Source: core/src/main/scala/org/apache/spark/InternalAccumulator.scala
#pragma once
namespace cspark {
struct InternalAccumulator {
    static constexpr const char *metrics_prefix = "internal.metrics.";
    static constexpr const char *shuffle_read_metrics_prefix = "internal.metrics.shuffle.read.";
    static constexpr const char *shuffle_write_metrics_prefix = "internal.metrics.shuffle.write.";
    static constexpr const char *output_metrics_prefix = "internal.metrics.output.";
    static constexpr const char *input_metrics_prefix = "internal.metrics.input.";
    static constexpr const char *shuffle_push_read_metrics_prefix = "internal.metrics.shuffle.push.read.";
    static constexpr const char *executor_deserialize_time = "internal.metrics.executorDeserializeTime";
    static constexpr const char *executor_deserialize_cpu_time = "internal.metrics.executorDeserializeCpuTime";
    static constexpr const char *executor_run_time = "internal.metrics.executorRunTime";
    static constexpr const char *executor_cpu_time = "internal.metrics.executorCpuTime";
    static constexpr const char *result_size = "internal.metrics.resultSize";
    static constexpr const char *jvm_gc_time = "internal.metrics.jvmGCTime";
    static constexpr const char *result_serialization_time = "internal.metrics.resultSerializationTime";
    static constexpr const char *memory_bytes_spilled = "internal.metrics.memoryBytesSpilled";
    static constexpr const char *disk_bytes_spilled = "internal.metrics.diskBytesSpilled";
    static constexpr const char *peak_execution_memory = "internal.metrics.peakExecutionMemory";
    static constexpr const char *peak_on_heap_execution_memory = "internal.metrics.peakOnHeapExecutionMemory";
    static constexpr const char *peak_off_heap_execution_memory = "internal.metrics.peakOffHeapExecutionMemory";
    static constexpr const char *updated_block_statuses = "internal.metrics.updatedBlockStatuses";
    static constexpr const char *test_accum = "internal.metrics.testAccumulator";
    struct ShuffleRead {
        static constexpr const char *remote_blocks_fetched = "internal.metrics.shuffle.read.remoteBlocksFetched";
        static constexpr const char *local_blocks_fetched = "internal.metrics.shuffle.read.localBlocksFetched";
        static constexpr const char *remote_bytes_read = "internal.metrics.shuffle.read.remoteBytesRead";
        static constexpr const char *remote_bytes_read_to_disk = "internal.metrics.shuffle.read.remoteBytesReadToDisk";
        static constexpr const char *local_bytes_read = "internal.metrics.shuffle.read.localBytesRead";
        static constexpr const char *fetch_wait_time = "internal.metrics.shuffle.read.fetchWaitTime";
        static constexpr const char *records_read = "internal.metrics.shuffle.read.recordsRead";
        static constexpr const char *remote_reqs_duration = "internal.metrics.shuffle.read.remoteReqsDuration";
        static constexpr const char *corrupt_merged_block_chunks = "internal.metrics.shuffle.push.read.corruptMergedBlockChunks";
        static constexpr const char *merged_fetch_fallback_count = "internal.metrics.shuffle.push.read.mergedFetchFallbackCount";
        static constexpr const char *remote_merged_blocks_fetched = "internal.metrics.shuffle.push.read.remoteMergedBlocksFetched";
        static constexpr const char *local_merged_blocks_fetched = "internal.metrics.shuffle.push.read.localMergedBlocksFetched";
        static constexpr const char *remote_merged_chunks_fetched = "internal.metrics.shuffle.push.read.remoteMergedChunksFetched";
        static constexpr const char *local_merged_chunks_fetched = "internal.metrics.shuffle.push.read.localMergedChunksFetched";
        static constexpr const char *remote_merged_bytes_read = "internal.metrics.shuffle.push.read.remoteMergedBytesRead";
        static constexpr const char *local_merged_bytes_read = "internal.metrics.shuffle.push.read.localMergedBytesRead";
        static constexpr const char *remote_merged_reqs_duration = "internal.metrics.shuffle.push.read.remoteMergedReqsDuration";
    };
    struct ShuffleWrite {
        static constexpr const char *bytes_written = "internal.metrics.shuffle.write.bytesWritten";
        static constexpr const char *records_written = "internal.metrics.shuffle.write.recordsWritten";
        static constexpr const char *write_time = "internal.metrics.shuffle.write.writeTime";
    };
    struct Output {
        static constexpr const char *bytes_written = "internal.metrics.output.bytesWritten";
        static constexpr const char *records_written = "internal.metrics.output.recordsWritten";
    };
    struct Input {
        static constexpr const char *bytes_read = "internal.metrics.input.bytesRead";
        static constexpr const char *records_read = "internal.metrics.input.recordsRead";
    };
    static constexpr const char *collect_metrics_accumulator = "internal.metrics.collectMetricsAccumulator";
};
}
