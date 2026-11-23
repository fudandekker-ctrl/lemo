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
#include "cspark/rdd/shuffle_write_processor.hpp"
#include "cspark/rdd/shuffle_dependency.hpp"
#include "cspark/rdd/task_metrics.hpp"
namespace cspark::shuffle {
ShuffleWriteProcessor::ShuffleWriteProcessor(std::shared_ptr<SparkEnv> environment)
    : environment_(std::move(environment)) {
    if (!environment_) throw std::invalid_argument("ShuffleWriteProcessor requires its task environment");
}
std::shared_ptr<ShuffleWriteMetricsReporter> ShuffleWriteProcessor::create_metrics_reporter(TaskContext &context) {
    auto metrics=context.task_metrics();
    if (!metrics) throw std::logic_error("ShuffleWriteProcessor TaskMetrics reporter is not connected");
    return metrics->shuffle_write_metrics;
}
std::shared_ptr<scheduler::MapStatus> ShuffleWriteProcessor::write(IteratorNode &inputs,
    rdd::ShuffleDependencyNode &dependency,int64_t map_id,int32_t map_index,TaskContext &context) {
    (void)map_index; // Used by the still unsupported source block-push path.
    // Capability refusal precedes any output. Enabled merge must not silently
    // become ordinary shuffle or return a status without the required push.
    if (dependency.shuffle_merge_allowed() || !dependency.shuffle_merge_finalized())
        throw std::logic_error("ShuffleWriteProcessor push backend is not connected");
    // Reporter must outlive both successful and failed stop, including a
    // writer that retains the reference supplied by get_writer.
    std::shared_ptr<ShuffleWriteMetricsReporter> metrics;
    std::shared_ptr<ShuffleWriter> writer;
    try {
        auto manager=environment_->shuffle_manager();
        if (!manager) throw std::logic_error("ShuffleWriteProcessor manager is not connected");
        metrics=create_metrics_reporter(context);
        if (!metrics) throw std::logic_error("ShuffleWriteProcessor reporter is null");
        writer=manager->get_writer(dependency.shuffle_handle(),map_id,context,metrics);
        if (!writer) throw std::logic_error("ShuffleWriteProcessor writer is null");
        writer->write(inputs);
        auto status=writer->stop(true);
        if (!status) throw std::logic_error("ShuffleWriteProcessor successful stop returned no MapStatus");
        return status;
    } catch (...) {
        // Cleanup is best effort after any C++ exception, including exceptions
        // from write/stop(true). Never replace the original failure.
        try { if (writer) writer->stop(false); } catch (...) {}
        throw;
    }
}
} // namespace cspark::shuffle
