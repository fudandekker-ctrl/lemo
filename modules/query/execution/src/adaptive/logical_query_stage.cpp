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
#include "lemo/execution/adaptive/logical_query_stage.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/aggregate/base_aggregate_exec.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::execution::adaptive {
namespace {
using Stats = catalyst::Statistics;
using PP = SparkPlan::Ptr;
using OrderedAggregate = aggregate::BaseAggregateExec<PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>>;
bool global_aggregate(const PP &plan) {
    if (const auto aggregate=CurrentAccess::get().cast<const aggregate::BaseAggregateExec<>>(plan)) return aggregate->grouping_expressions().empty();
    if (const auto aggregate=CurrentAccess::get().cast<const OrderedAggregate>(plan)) return aggregate->grouping_expressions().empty();
    return false;
}
// Outer optional means a pattern matched; inner optional means statistics.
// A first matched-but-unmaterialized stage must not fall through to siblings.
std::optional<std::optional<Stats>> first_stage(const PP &plan) {
    if (const auto stage = CurrentAccess::get().cast<const QueryStageExec>(plan)) return std::optional<std::optional<Stats>>(std::in_place, stage->compute_stats());
    for (const auto &child : plan->children()) if (auto result = first_stage(child)) return result;
    return {};
}
std::optional<std::optional<Stats>> physical_stats(const PP &plan) {
    if (global_aggregate(plan)) {
        auto nested = first_stage(plan);
        auto result = nested ? *nested : std::optional<Stats>{};
        if (result && result->row_count == catalyst::BigInt(0)) result->row_count = catalyst::BigInt(1);
        return std::optional<std::optional<Stats>>(std::in_place, std::move(result));
    }
    if (const auto stage = CurrentAccess::get().cast<const QueryStageExec>(plan)) return std::optional<std::optional<Stats>>(std::in_place, stage->compute_stats());
    for (const auto &child : plan->children()) if (auto result = physical_stats(child)) return result;
    return {};
}
}
LogicalQueryStage::GCArgs LogicalQueryStage::prepare(PlanningOwnerAccess &access,catalyst::LogicalPlan::Ptr logical,SparkPlan::Ptr physical,catalyst::StatisticsOptions options){
    auto origin=capture_origin();auto children=catalyst::LeafLike<catalyst::LogicalPlan>::prepare_children(access,{});
    const bool streaming=logical && logical->is_streaming();
    auto ordering=physical?physical->output_ordering():catalyst::SortOrder::Ordering{};
    if(!logical || !physical)throw std::invalid_argument("LogicalQueryStage requires logical and physical plans");
    StoredOrdering stored;stored.reserve(ordering.size());for(const auto &order:ordering)stored.push_back(access.member(order));
    return {std::move(origin),std::move(children),{access.member(logical),access.member(physical),streaming,std::move(stored),catalyst::FieldCodec<catalyst::StatisticsOptions>::store(access,std::move(options))}};
}
catalyst::Statistics LogicalQueryStage::compute_stats(const catalyst::StatisticsOptions &options) const {
    const auto result = physical_stats(physical_spark_plan());
    return result && *result ? **result : logical_plan()->stats(options);
}
std::string LogicalQueryStage::arg_string(int32_t fields) const {
    // TreeNode.argString includes both Product fields: neither retained plan
    // is an ordinary/inner child of this logical leaf.
    const auto logical = logical_plan()->simple_string(fields);
    const auto physical = physical_spark_plan()->simple_string(fields);
    return logical + ", " + physical;
}
std::optional<int64_t> LogicalQueryStage::max_rows() const {
    const auto rows = stats(options()).row_count;
    if (!rows) return {};
    const auto maximum = std::numeric_limits<int64_t>::max();
    if (*rows > maximum) return maximum;
    // Source BigInt.min(Long.MaxValue).toLong retains the low signed 64 bits.
    // Runtime Stage statistics are nonnegative, but fallback LP statistics
    // are not constrained here. boost's narrowing would saturate below MIN.
    const catalyst::BigInt modulus = catalyst::BigInt(1) << 64;
    catalyst::BigInt narrowed = *rows % modulus;
    if (narrowed < std::numeric_limits<int64_t>::min()) narrowed += modulus;
    return narrowed.convert_to<int64_t>();
}
bool LogicalQueryStage::is_materialized() const {
    return physical_spark_plan()->exists([](const PP &node) {
        const auto stage = CurrentAccess::get().cast<const QueryStageExec>(node);
        return stage && stage->is_materialized();
    });
}
bool LogicalQueryStage::is_direct_stage() const { return bool(CurrentAccess::get().cast<const QueryStageExec>(physical_spark_plan())); }
std::vector<catalyst::TreePattern> LogicalQueryStage::node_patterns() const {
    std::vector<catalyst::TreePattern> patterns{catalyst::TreePattern::LOGICAL_QUERY_STAGE};
    if (CurrentAccess::get().cast<const catalyst::RepartitionOperation>(logical_plan())) patterns.push_back(catalyst::TreePattern::REPARTITION_OPERATION);
    return patterns;
}
catalyst::LogicalPlan::Ptr LogicalQueryStage::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("LogicalQueryStage is a logical leaf");
    auto access = CurrentAccess::get();
    return catalyst::NodeFactory<LogicalQueryStage>::make(access,logical_plan(), physical_spark_plan(), options());
}
catalyst::LogicalPlan::Ptr LogicalQueryStage::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("LogicalQueryStage has no ordinary expressions");
    return copy_with_children({});
}
bool LogicalQueryStage::same_parameters(const catalyst::LogicalPlan &plan) const {
    const auto &other = static_cast<const LogicalQueryStage &>(plan);
    return logical_plan()->fast_equals(*other.logical_plan()) && physical_spark_plan()->fast_equals(*other.physical_spark_plan());
}
size_t LogicalQueryStage::parameter_hash() const { return logical_plan()->hash_code() * 31U + physical_spark_plan()->hash_code(); }
} // namespace lemo::execution::adaptive
