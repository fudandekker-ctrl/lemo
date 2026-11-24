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
#include <chrono>
namespace cspark::execution::adaptive {
QueryStageExec::GCBase QueryStageExec::prepare_stage(PlanningOwnerAccess &access, int32_t id,
        Ptr plan, std::string class_name, NativeQueryStageCells cells) {
    if (!plan) throw std::invalid_argument("QueryStageExec requires its retained physical plan");
    auto stored_plan = access.member(plan);
    auto name = std::move(class_name) + "-" + std::to_string(id);
    auto native_cells = catalyst::qualify_native(std::move(cells));
    return {LeafExecNode::prepare_base(access), StageFields{id, stored_plan, std::move(name), std::move(native_cells)}};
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
    plan()->cleanup_resources();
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
    return id() == stage.id() && plan()->fast_equals(*stage.plan());
}
size_t QueryStageExec::parameter_hash() const { return std::hash<int32_t>{}(id()) * 31U + plan()->hash_code(); }
ExchangeQueryStageExec::GCBase ExchangeQueryStageExec::prepare_exchange(PlanningOwnerAccess &access,
        int32_t id, Ptr plan, Ptr canonicalized, std::string class_name, NativeQueryStageCells cells) {
    if (!canonicalized) throw std::invalid_argument("Exchange query stage requires its pre-optimization canonical plan");
    auto stored = access.member(canonicalized);
    return {prepare_stage(access, id, plan, std::move(class_name), std::move(cells)), {stored}};
}
bool ExchangeQueryStageExec::same_parameters(const SparkPlan &other) const {
    return QueryStageExec::same_parameters(other) && canonicalized_plan()->fast_equals(*static_cast<const ExchangeQueryStageExec &>(other).canonicalized_plan());
}
size_t ExchangeQueryStageExec::parameter_hash() const { return QueryStageExec::parameter_hash() * 31U + canonicalized_plan()->hash_code(); }

namespace {
ShuffleExchangeRuntime::ShufflePtr actual_shuffle(const SparkPlan::Ptr &plan) {
    if (const auto shuffle = catalyst::CurrentAccess::get().cast<const exchange::ShuffleExchangeLike>(plan)) return shuffle;
    if (const auto reused = catalyst::CurrentAccess::get().cast<const exchange::ReusedExchangeExec>(plan))
        if (const auto shuffle = catalyst::CurrentAccess::get().cast<const exchange::ShuffleExchangeLike>(reused->child())) return shuffle;
    throw std::invalid_argument("ShuffleQueryStage requires its actual ShuffleExchangeLike or ReusedExchangeExec");
}
void require_shuffle(bool valid, const char *message) {
    if (!valid) throw std::logic_error(message);
}
}
ShuffleQueryStageExec::Prepared ShuffleQueryStageExec::prepare(PlanningOwnerAccess &access, int32_t id,
        Ptr plan, Ptr canonicalized, NativeShuffleRuntime runtime, NativeQueryStageCells cells) {
    auto shuffle = access.member(actual_shuffle(plan));
    auto native_runtime = catalyst::qualify_native(std::move(runtime));
    return {{prepare_exchange(access, id, plan, canonicalized, "ShuffleQueryStageExec", std::move(cells)),
        {shuffle, std::move(native_runtime)}}};
}
ShuffleQueryStageExec::ShuffleQueryStageExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : ExchangeQueryStageExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
QueryStageExec::MaterializationFuture ShuffleQueryStageExec::do_materialize() const {
    return runtime()->submit_shuffle_job(shuffle());
}
void ShuffleQueryStageExec::do_cancel(const std::string &reason) const {
    runtime()->cancel_shuffle_job(shuffle(), reason);
}
catalyst::Statistics ShuffleQueryStageExec::get_runtime_statistics() const {
    return runtime()->runtime_statistics(shuffle());
}
ShuffleQueryStageExec::MapStatsPtr ShuffleQueryStageExec::map_stats() const {
    const auto result = result_option()->get();
    require_shuffle(result->has_value(), "ShuffleQueryStage map statistics require published materialization");
    const auto stats = std::any_cast<MapStatsPtr>(&**result);
    require_shuffle(stats != nullptr, "ShuffleQueryStage materialization has an invalid typed payload");
    return *stats;
}
PlanningBorrow<const ExchangeQueryStageExec> ShuffleQueryStageExec::new_reuse_instance(int32_t id, Attributes output) const {
    auto access = catalyst::CurrentAccess::get();
    auto reused = catalyst::NodeFactory<exchange::ReusedExchangeExec>::make(access, std::move(output), shuffle());
    return catalyst::NodeFactory<ShuffleQueryStageExec>::make(access, id, reused, canonicalized_plan(), native_runtime(), cells());
}
SparkPlan::Ptr ShuffleQueryStageExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ShuffleQueryStage remains a physical leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ShuffleQueryStageExec>::make(access, id(), plan(), canonicalized_plan(), native_runtime());
}
void ShuffleQueryStageCompletion::success(const ShuffleQueryStageExec &stage, ShuffleQueryStageExec::MapStatsPtr stats) {
    require_shuffle(!stage.has_failed(), "failed ShuffleQueryStage cannot publish a late success");
    const auto future = stage.materialize();
    require_shuffle(future.wait_for(std::chrono::seconds(0)) == std::future_status::ready,
        "ShuffleQueryStage cannot publish a pending submission");
    const auto &payload = future.get();
    const auto actual = std::any_cast<ShuffleQueryStageExec::MapStatsPtr>(&payload);
    require_shuffle(actual && *actual == stats,
        "ShuffleQueryStage success differs from its actual runtime submission");
    const auto previous = stage.result_option()->get();
    if (previous->has_value()) {
        const auto old = std::any_cast<ShuffleQueryStageExec::MapStatsPtr>(&**previous);
        require_shuffle(old && *old == stats, "ShuffleQueryStage success conflicts with published materialization");
        return;
    }
    stage.result_option()->set(std::optional<std::any>(std::any(std::move(stats))));
}
void ShuffleQueryStageCompletion::failure(const ShuffleQueryStageExec &stage, std::exception_ptr error) {
    require_shuffle(bool(error), "ShuffleQueryStage failure requires its actual exception");
    require_shuffle(!stage.is_materialized(), "materialized ShuffleQueryStage cannot accept a late failure");
    const auto previous = stage.error()->get();
    if (previous->has_value()) {
        require_shuffle(**previous == error, "ShuffleQueryStage failure conflicts with its published exception");
        return;
    }
    stage.error()->set(std::optional<std::exception_ptr>(std::move(error)));
}
} // namespace cspark::execution::adaptive
