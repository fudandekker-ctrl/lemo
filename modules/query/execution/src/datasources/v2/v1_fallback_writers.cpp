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
// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/v1_fallback_writers.hpp"
#include "lemo/catalyst/connector/metric/custom_metric.hpp"
namespace lemo::execution::datasources::v2 {
V1FallbackWriters::GCBase V1FallbackWriters::prepare_base(PlanningOwnerAccess &access, QueryExecutionSession::Ptr session,
        PlanningBorrow<const catalyst::connector::V1Write> write) {
    auto origin = capture_origin();
    auto captured = prepare_session(access, session);
    if (!write) throw std::invalid_argument("V1FallbackWriters requires its V1Write");
    metric::SQLMetricMap metrics;
    // Source val is eager, including supportedCustomMetrics and one factory
    // call per entry before toMap collapses duplicate names. Never fake an
    // empty map for a writer that actually declares custom metrics.
    for (auto custom : write->supported_custom_metrics()) {
        if (!custom) throw std::invalid_argument("null V1FallbackWriters custom metric");
        auto name = custom->name();
        auto context = session->spark_context();
        if (!context) throw std::logic_error("V1FallbackWriters metrics require the actual SparkContext");
        metrics[std::move(name)] = metric::SQLMetrics::create_v2_custom_metric(*context, *custom);
    }
    return {std::move(origin), prepare_children(access, {}), captured, catalyst::qualify_native(metric::SQLMetricMapLease::acquire(metrics))};
}
CollectedPlanResult::Ptr V1FallbackWriters::run() const {
    throw std::logic_error("V1FallbackWriters execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
