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
#include "lemo/execution/aggregate/sort_aggregate_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution::aggregate {
SortAggregateExec::Prepared SortAggregateExec::prepare(PlanningOwnerAccess &access,
        std::optional<Expressions> required, bool streaming, std::optional<int32_t> partitions,
        NamedList groups, AggregateList aggregates, Attributes attributes, int32_t offset,
        NamedList results, Ptr child, catalyst::AliasProjectionOptions options, bool require_all) {
    std::optional<StoredExpressions> stored_required;
    if (required) stored_required = store_sequence(access, *required);
    return {{prepare_base(access, options, std::move(child)),
        {std::move(stored_required), streaming, partitions, store_sequence(access, groups),
         store_sequence(access, aggregates), store_sequence(access, attributes), offset,
         store_sequence(access, results), require_all}}};
}
SortAggregateExec::SortAggregateExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Base(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
catalyst::SortOrder::Ordering SortAggregateExec::ordering_expressions() const {
    auto access = catalyst::CurrentAccess::get();
    catalyst::SortOrder::Ordering result;
    for (const auto &group : grouping_expressions()) result.push_back(catalyst::NodeFactory<catalyst::SortOrder>::make(access, group, catalyst::SortDirection::ascending()));
    return result;
}
std::vector<catalyst::SortOrder::Ordering> SortAggregateExec::required_child_ordering() const { return {ordering_expressions()}; }
SparkPlan::Expressions SortAggregateExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(required_child_distribution_expressions(), grouping_expressions(), aggregate_expressions(), aggregate_attributes(), result_expressions());
}
PlanningBorrow<const SortAggregateExec> SortAggregateExec::with_aggregate_expressions_and_child(AggregateList expressions, Ptr new_child) const {
    auto access = catalyst::CurrentAccess::get();
    auto result = catalyst::NodeFactory<SortAggregateExec>::make(access, required_child_distribution_expressions(), is_streaming(), num_shuffle_partitions(), grouping_expressions(), std::move(expressions),
        aggregate_attributes(), initial_input_buffer_offset(), result_expressions(), std::move(new_child), alias_projection_options(), require_all_cluster_keys_for_distribution());
    result->copy_tags_from(*this);
    return result;
}
SparkPlan::Ptr SortAggregateExec::copy_with_children(Children children) const {
    auto access = catalyst::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("SortAggregate requires one child");
    return catalyst::NodeFactory<SortAggregateExec>::make(access, required_child_distribution_expressions(), is_streaming(), num_shuffle_partitions(), grouping_expressions(), aggregate_expressions(), aggregate_attributes(), initial_input_buffer_offset(), result_expressions(),
        children[0], alias_projection_options(), require_all_cluster_keys_for_distribution());
}
SparkPlan::Ptr SortAggregateExec::copy_with_expressions(Expressions expressions) const {
    auto access = catalyst::CurrentAccess::get();
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto required = rewrite.rewrite(required_child_distribution_expressions());
    auto groups = rewrite.rewrite(grouping_expressions());
    auto aggregates = rewrite.rewrite(aggregate_expressions());
    auto attributes = rewrite.rewrite(aggregate_attributes());
    auto results = rewrite.rewrite(result_expressions());
    rewrite.require_consumed();
    return catalyst::NodeFactory<SortAggregateExec>::make(access, required, is_streaming(), num_shuffle_partitions(), groups, aggregates, attributes, initial_input_buffer_offset(), results,
        child(), alias_projection_options(), require_all_cluster_keys_for_distribution());
}
bool SortAggregateExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const SortAggregateExec &>(plan);
    if(require_all_cluster_keys_for_distribution()!=other.require_all_cluster_keys_for_distribution())return false;
    if (required_child_distribution_expressions().has_value() != other.required_child_distribution_expressions().has_value() || is_streaming() != other.is_streaming() || num_shuffle_partitions() != other.num_shuffle_partitions() ||
        initial_input_buffer_offset() != other.initial_input_buffer_offset() || alias_projection_options().candidate_limit != other.alias_projection_options().candidate_limit ||
        alias_projection_options().empty_to_null_ordering_compatible != other.alias_projection_options().empty_to_null_ordering_compatible) return false;
    // Preserve constructor sequence boundaries even when one expression field is empty.
    if ((required_child_distribution_expressions() ? required_child_distribution_expressions()->size() : 0) != (other.required_child_distribution_expressions() ? other.required_child_distribution_expressions()->size() : 0) || grouping_expressions().size() != other.grouping_expressions().size() ||
        aggregate_expressions().size() != other.aggregate_expressions().size() || aggregate_attributes().size() != other.aggregate_attributes().size() || result_expressions().size() != other.result_expressions().size()) return false;
    const auto ours = expression_arguments(), theirs = other.expression_arguments();
    for (size_t index = 0; index < ours.size(); ++index) if (!ours[index]->fast_equals(*theirs[index])) return false;
    return true;
}
size_t SortAggregateExec::parameter_hash() const {
    size_t hash = static_cast<size_t>(is_streaming()) + 31 * static_cast<size_t>(initial_input_buffer_offset());
    auto append = [&](size_t value) { hash = hash * 31U + value; };
    append(required_child_distribution_expressions().has_value()); append(num_shuffle_partitions() ? std::hash<int32_t>{}(*num_shuffle_partitions()) : 0);
    append(grouping_expressions().size()); append(aggregate_expressions().size()); append(aggregate_attributes().size()); append(result_expressions().size());
    append(static_cast<size_t>(alias_projection_options().candidate_limit)); append(alias_projection_options().empty_to_null_ordering_compatible);
    append(require_all_cluster_keys_for_distribution());
    for (const auto &expr : expression_arguments()) append(expr->hash_code());
    return hash;
}
namespace {
std::string expression_list(const SparkPlan::Expressions &expressions, int32_t max_fields) {
    std::string result = "[";
    const auto limit = std::min(lemo::catalyst::diagnostic_field_count(max_fields), expressions.size());
    for (size_t i = 0; i < limit; ++i) {
        if (i) result += ", ";
        result += expressions[i]->simple_string(max_fields);
    }
    if (limit < expressions.size()) result += (limit ? ", " : "") + std::string("... ") +
        std::to_string(expressions.size() - limit) + " more fields";
    return result + ']';
}
}
std::string SortAggregateExec::arg_string(int32_t max_fields) const {
    return "key=" + expression_list(as_expressions(grouping_expressions()), max_fields) +
        ", functions=" + expression_list(as_expressions(aggregate_expressions()), max_fields);
}
std::string SortAggregateExec::simple_string(int32_t max_fields) const { return "SortAggregate(" + arg_string(max_fields) + ')'; }
std::string SortAggregateExec::verbose_string(int32_t max_fields) const {
    return "SortAggregate(" + arg_string(max_fields) + ", output=" + expression_list(as_expressions(output()), max_fields) + ')';
}
catalyst::AnyTreeNode::JsonFields SortAggregateExec::json_fields() const {
    return {{"isStreaming", is_streaming() ? "true" : "false"},
        {"numShufflePartitions", num_shuffle_partitions() ? std::to_string(*num_shuffle_partitions()) : "null"},
        {"initialInputBufferOffset", std::to_string(initial_input_buffer_offset())}};
}
PlanningRDD::Ptr SortAggregateExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->sort_aggregate(catalyst::CurrentAccess::get().cast<const SortAggregateExec>(self()), child()->execute());
    if (!result) throw std::logic_error("SortAggregate RDD backend returned null");
    return result;
}
PlanningBorrow<const SortAggregateExec> detail::make_sort_aggregate(std::optional<SparkPlan::Expressions> required,
    bool streaming, std::optional<int32_t> partitions, std::vector<PlanningBorrow<const catalyst::NamedExpression>> groups,
    std::vector<PlanningBorrow<const catalyst::AggregateExpression>> aggregates, SparkPlan::Attributes attributes,
    int32_t offset, std::vector<PlanningBorrow<const catalyst::NamedExpression>> results, SparkPlan::Ptr child,
    catalyst::AliasProjectionOptions options, bool require_all) {
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<SortAggregateExec>::make(access, std::move(required), streaming, partitions, std::move(groups), std::move(aggregates),
        std::move(attributes), offset, std::move(results), std::move(child), options, require_all);
}
} // namespace lemo::execution::aggregate
