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
#include "cspark/rdd/shuffle_services.hpp"
#include "cspark/rdd/shuffle_writer.hpp"
namespace cspark::shuffle {
class ShuffleWriteProcessor {
public:
    // Explicit task-owned environment adapts source SparkEnv.get, without a
    // process-global singleton or a second output-selection authority.
    explicit ShuffleWriteProcessor(std::shared_ptr<SparkEnv>);
    virtual ~ShuffleWriteProcessor() = default;
    virtual std::shared_ptr<scheduler::MapStatus> write(IteratorNode &,
        rdd::ShuffleDependencyNode &,int64_t map_id,int32_t map_index,TaskContext &);
protected:
    virtual std::shared_ptr<ShuffleWriteMetricsReporter> create_metrics_reporter(TaskContext &);
private:
    const std::shared_ptr<SparkEnv> environment_;
};
} // namespace cspark::shuffle
