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
// Spark 4.0.1 AggregateInPandasExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/python/aggregate_in_pandas_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::execution::python {
namespace {
template<class Sequence> std::string show(const Sequence &values, int32_t limit, bool json = false) {
    std::string result = "[";
    for (size_t i = 0; i < std::min(lemo::catalyst::diagnostic_field_count(limit), values.size()); ++i) {
        if (i) result += ',';
        result += json ? values[i]->to_json() : values[i]->simple_string(limit);
    }
    return result + ']';
}
}
AggregateInPandasExec::GCArgs AggregateInPandasExec::prepare(PlanningOwnerAccess &access, NamedList groups,
        Aggregates aggregates, NamedList results, Ptr child) {
    return prepare(access, std::move(groups), std::move(aggregates), std::move(results), child, CopyMetrics{prepare_python_metrics(access)});
}
AggregateInPandasExec::GCArgs AggregateInPandasExec::prepare(PlanningOwnerAccess &access, NamedList groups,
        Aggregates aggregates, NamedList results, Ptr child, CopyMetrics captured) {
    auto base = UnaryExecNode::prepare_base(access, child);
    const auto store = [&](const auto &values) {
        for (auto value : values) if (!value) throw std::invalid_argument("null AggregateInPandasExec expression");
        return catalyst::FieldCodec<std::decay_t<decltype(values)>>::store(access, values);
    };
    auto stored_groups = store(groups), stored_results = store(results);
    auto stored_aggregates = store(aggregates);
    Attributes output;
    for (auto result : results) output.push_back(result->to_attribute());
    std::optional<PlanningBorrow<const catalyst::NamedExpression>> session;
    for (auto group : groups) if (group->metadata().contains("spark.sessionWindow")) { session = group; break; }
    NamedList without;
    for (auto group : groups) if (!session || !group->semantic_equals(**session)) without.push_back(group);
    Functions functions;
    for (auto aggregate : aggregates) {
        auto function = access.cast<const catalyst::PythonUDAF>(aggregate->aggregate_function());
        if (!function) throw std::invalid_argument("AggregateInPandasExec aggregateFunction must be PythonUDAF");
        functions.push_back(function);
    }
    return {std::move(base), Fields(std::make_tuple(std::move(stored_groups), std::move(stored_aggregates), std::move(stored_results),
        store(output), catalyst::FieldCodec<decltype(session)>::store(access, session), store(without), store(functions))), std::move(captured.metrics)};
}
AggregateInPandasExec::Distributions AggregateInPandasExec::required_child_distribution() const {
    auto groups = grouping_expressions();
    auto access = catalyst::CurrentAccess::get();
    if (groups.empty()) return {catalyst::NodeFactory<catalyst::AllTuples>::make(access)};
    return {catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access, Expressions(groups.begin(), groups.end()),
        sql::internal::SQLConf::get()->require_all_cluster_keys_for_distribution())};
}
AggregateInPandasExec::Orderings AggregateInPandasExec::required_child_ordering() const {
    auto keys = grouping_without_session_expressions();
    if (auto session = session_window_option()) keys.push_back(*session);
    catalyst::SortOrder::Ordering ordering;
    auto access = catalyst::CurrentAccess::get();
    for (auto key : keys) ordering.push_back(catalyst::NodeFactory<catalyst::SortOrder>::make(access, key, catalyst::SortDirection::ascending()));
    return {ordering};
}
SparkPlan::Expressions AggregateInPandasExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(grouping_expressions(), agg_expressions(), result_expressions());
}
SparkPlan::Ptr AggregateInPandasExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("AggregateInPandasExec requires one child");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AggregateInPandasExec>::make(access, grouping_expressions(), agg_expressions(), result_expressions(), children[0],
        CopyMetrics{prepare_python_metrics_for_copy(access)});
}
SparkPlan::Ptr AggregateInPandasExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto groups = rewrite.rewrite(grouping_expressions());
    auto aggregates = rewrite.rewrite(agg_expressions());
    auto results = rewrite.rewrite(result_expressions());
    rewrite.require_consumed();
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<AggregateInPandasExec>::make(access, groups, aggregates, results, child(), CopyMetrics{prepare_python_metrics_for_copy(access)});
}
bool AggregateInPandasExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const AggregateInPandasExec &>(plan);
    if (grouping_expressions().size() != other.grouping_expressions().size() || agg_expressions().size() != other.agg_expressions().size() ||
        result_expressions().size() != other.result_expressions().size()) return false;
    const auto ours = expression_arguments(), theirs = other.expression_arguments();
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
    return true;
}
size_t AggregateInPandasExec::parameter_hash() const {
    size_t hash = grouping_expressions().size(); hash = hash * 31U + agg_expressions().size(); hash = hash * 31U + result_expressions().size();
    for (auto expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
    return hash;
}
std::string AggregateInPandasExec::arg_string(int32_t limit) const {
    return show(grouping_expressions(), limit) + ',' + show(agg_expressions(), limit) + ',' + show(result_expressions(), limit);
}
SparkPlan::JsonFields AggregateInPandasExec::json_fields() const {
    return {{"groupingExpressions", show(grouping_expressions(), grouping_expressions().size(), true)},
        {"aggExpressions", show(agg_expressions(), agg_expressions().size(), true)}, {"resultExpressions", show(result_expressions(), result_expressions().size(), true)}};
}
PlanningRDD::Ptr AggregateInPandasExec::do_execute() const {
    throw std::logic_error("AggregateInPandasExec execution is not implemented (definition-only translation)");
}
} // namespace lemo::execution::python
