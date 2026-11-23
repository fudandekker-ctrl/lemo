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
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/execution/adaptive/query_stage_exec.hpp"
namespace cspark::execution::adaptive {
QueryStageExec::QueryStageExec(int32_t id, Ptr plan, std::string class_name)
    : stage_id_(id), plan_(std::move(plan)), name_(std::move(class_name) + "-" + std::to_string(id)) {
    if (!plan_) throw std::invalid_argument("QueryStageExec requires its retained physical plan");
}
QueryStageExec::MaterializationFuture QueryStageExec::materialize() const {
    // No once flag and no result/error publication here. The source concrete
    // Exchange owns job submission; the AQE event owner publishes completion.
    auto future = do_materialize();
    if (!future.valid()) throw std::logic_error("QueryStageExec materialization returned invalid future");
    return future;
}
std::optional<catalyst::Statistics> QueryStageExec::compute_stats() const {
    if (!is_materialized()) return {};
    auto result = get_runtime_statistics();
    result.size_in_bytes = std::max(result.size_in_bytes, catalyst::BigInt(0));
    if (result.row_count) result.row_count = std::max(*result.row_count, catalyst::BigInt(0));
    result.is_runtime = true;
    return result;
}
void QueryStageExec::cleanup_resources() const {
    plan_->cleanup_resources();
    SparkPlan::cleanup_resources();
}
std::string QueryStageExec::simple_string_with_node_id() const {
    const auto stats = compute_stats();
    return SparkPlan::simple_string_with_node_id() + (stats ? ", " + stats->to_string() : std::string{});
}
SparkPlan::Ptr QueryStageExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("QueryStageExec has no ordinary expression fields");
    return copy_with_children({});
}
bool QueryStageExec::same_parameters(const SparkPlan &other) const {
    const auto &stage = static_cast<const QueryStageExec &>(other);
    return stage_id_ == stage.stage_id_ && plan_->fast_equals(*stage.plan_);
}
size_t QueryStageExec::parameter_hash() const { return std::hash<int32_t>{}(stage_id_) * 31U + plan_->hash_code(); }
ExchangeQueryStageExec::ExchangeQueryStageExec(int32_t id, Ptr plan, Ptr canonicalized, std::string class_name)
    : QueryStageExec(id, std::move(plan), std::move(class_name)), canonicalized_(std::move(canonicalized)) {
    if (!canonicalized_) throw std::invalid_argument("Exchange query stage requires its pre-optimization canonical plan");
}
bool ExchangeQueryStageExec::same_parameters(const SparkPlan &other) const {
    return QueryStageExec::same_parameters(other) && canonicalized_->fast_equals(*static_cast<const ExchangeQueryStageExec &>(other).canonicalized_);
}
size_t ExchangeQueryStageExec::parameter_hash() const { return QueryStageExec::parameter_hash() * 31U + canonicalized_->hash_code(); }
} // namespace cspark::execution::adaptive
