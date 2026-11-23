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
#pragma once
#include <cstdint>
namespace cspark::shuffle {
// Fixed metrics.scala: reporters are single-consumer interfaces, not counters.
class ShuffleReadMetricsReporter {
public:
    virtual ~ShuffleReadMetricsReporter() = default;
    virtual void inc_remote_blocks_fetched(int64_t) = 0;
    virtual void inc_local_blocks_fetched(int64_t) = 0;
    virtual void inc_remote_bytes_read(int64_t) = 0;
    virtual void inc_remote_bytes_read_to_disk(int64_t) = 0;
    virtual void inc_local_bytes_read(int64_t) = 0;
    virtual void inc_fetch_wait_time(int64_t) = 0;
    virtual void inc_records_read(int64_t) = 0;
    virtual void inc_corrupt_merged_block_chunks(int64_t) = 0;
    virtual void inc_merged_fetch_fallback_count(int64_t) = 0;
    virtual void inc_remote_merged_blocks_fetched(int64_t) = 0;
    virtual void inc_local_merged_blocks_fetched(int64_t) = 0;
    virtual void inc_remote_merged_chunks_fetched(int64_t) = 0;
    virtual void inc_local_merged_chunks_fetched(int64_t) = 0;
    virtual void inc_remote_merged_bytes_read(int64_t) = 0;
    virtual void inc_local_merged_bytes_read(int64_t) = 0;
    virtual void inc_remote_reqs_duration(int64_t) = 0;
    virtual void inc_remote_merged_reqs_duration(int64_t) = 0;
};
class ShuffleWriteMetricsReporter {
public:
    virtual ~ShuffleWriteMetricsReporter() = default;
    virtual void inc_bytes_written(int64_t) = 0;
    virtual void inc_records_written(int64_t) = 0;
    virtual void inc_write_time(int64_t) = 0;
    virtual void dec_bytes_written(int64_t) = 0;
    virtual void dec_records_written(int64_t) = 0;
};
} // namespace cspark::shuffle
