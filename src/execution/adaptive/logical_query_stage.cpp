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
#include "cspark/execution/adaptive/logical_query_stage.hpp"
#include "cspark/execution/adaptive/query_stage_exec.hpp"
#include "cspark/execution/aggregate/base_aggregate_exec.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
namespace cspark::execution::adaptive {
namespace {
using Stats = catalyst::Statistics;
using PP = SparkPlan::Ptr;
using OrderedAggregate = aggregate::BaseAggregateExec<PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>>;
bool global_aggregate(const PP &plan) {
    if (const auto *aggregate = dynamic_cast<const aggregate::BaseAggregateExec<> *>(plan.get())) return aggregate->grouping_expressions().empty();
    if (const auto *aggregate = dynamic_cast<const OrderedAggregate *>(plan.get())) return aggregate->grouping_expressions().empty();
    return false;
}
// Outer optional means a pattern matched; inner optional means statistics.
// A first matched-but-unmaterialized stage must not fall through to siblings.
std::optional<std::optional<Stats>> first_stage(const PP &plan) {
    if (const auto stage = std::dynamic_pointer_cast<const QueryStageExec>(plan)) return std::optional<std::optional<Stats>>(std::in_place, stage->compute_stats());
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
    if (const auto stage = std::dynamic_pointer_cast<const QueryStageExec>(plan)) return std::optional<std::optional<Stats>>(std::in_place, stage->compute_stats());
    for (const auto &child : plan->children()) if (auto result = physical_stats(child)) return result;
    return {};
}
}
LogicalQueryStage::LogicalQueryStage(catalyst::LogicalPlan::Ptr logical, SparkPlan::Ptr physical, catalyst::StatisticsOptions options)
    : logical_(std::move(logical)), physical_(std::move(physical)), streaming_(logical_ && logical_->is_streaming()),
      ordering_(physical_ ? physical_->output_ordering() : catalyst::SortOrder::Ordering{}), options_(std::move(options)) {
    if (!logical_ || !physical_) throw std::invalid_argument("LogicalQueryStage requires logical and physical plans");
}
catalyst::Statistics LogicalQueryStage::compute_stats(const catalyst::StatisticsOptions &options) const {
    const auto result = physical_stats(physical_);
    return result && *result ? **result : logical_->stats(options);
}
std::optional<int64_t> LogicalQueryStage::max_rows() const {
    const auto rows = stats(options_).row_count;
    if (!rows) return {};
    const auto maximum = std::numeric_limits<int64_t>::max();
    return *rows > maximum ? maximum : rows->convert_to<int64_t>();
}
bool LogicalQueryStage::is_materialized() const {
    return physical_->exists([](const PP &node) {
        const auto stage = std::dynamic_pointer_cast<const QueryStageExec>(node);
        return stage && stage->is_materialized();
    });
}
bool LogicalQueryStage::is_direct_stage() const { return dynamic_cast<const QueryStageExec *>(physical_.get()) != nullptr; }
std::vector<catalyst::TreePattern> LogicalQueryStage::node_patterns() const {
    std::vector<catalyst::TreePattern> patterns{catalyst::TreePattern::LOGICAL_QUERY_STAGE};
    if (dynamic_cast<const catalyst::RepartitionOperation *>(logical_.get())) patterns.push_back(catalyst::TreePattern::REPARTITION_OPERATION);
    return patterns;
}
catalyst::LogicalPlan::Ptr LogicalQueryStage::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("LogicalQueryStage is a logical leaf");
    return std::make_shared<LogicalQueryStage>(logical_, physical_, options_);
}
catalyst::LogicalPlan::Ptr LogicalQueryStage::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("LogicalQueryStage has no ordinary expressions");
    return copy_with_children({});
}
bool LogicalQueryStage::same_parameters(const catalyst::LogicalPlan &plan) const {
    const auto &other = static_cast<const LogicalQueryStage &>(plan);
    return logical_->fast_equals(*other.logical_) && physical_->fast_equals(*other.physical_);
}
size_t LogicalQueryStage::parameter_hash() const { return logical_->hash_code() * 31U + physical_->hash_code(); }
} // namespace cspark::execution::adaptive
