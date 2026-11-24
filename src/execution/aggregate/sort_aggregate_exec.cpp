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
#include "cspark/execution/aggregate/sort_aggregate_exec.hpp"
#include "cspark/execution/spark_plan_rdd_backend.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
namespace cspark::execution::aggregate {
SortAggregateExec::SortAggregateExec(std::optional<Expressions> required, bool streaming,
    std::optional<int32_t> partitions, NamedList groups, AggregateList aggregates,
    Attributes attributes, int32_t offset, NamedList results, Ptr child, catalyst::AliasProjectionOptions options)
    : Base(options, std::move(child)), required_(std::move(required)), streaming_(streaming), partitions_(partitions),
      groups_(std::move(groups)), aggregates_(std::move(aggregates)), attributes_(std::move(attributes)),
      offset_(offset), results_(std::move(results)) {}
catalyst::SortOrder::Ordering SortAggregateExec::ordering_expressions() const {
    catalyst::SortOrder::Ordering result;
    for (const auto &group : groups_) result.push_back(std::make_shared<catalyst::SortOrder>(group, catalyst::SortDirection::ascending()));
    return result;
}
std::vector<catalyst::SortOrder::Ordering> SortAggregateExec::required_child_ordering() const { return {ordering_expressions()}; }
SparkPlan::Expressions SortAggregateExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(required_, groups_, aggregates_, attributes_, results_);
}
std::shared_ptr<const SortAggregateExec> SortAggregateExec::with_aggregate_expressions_and_child(AggregateList expressions, Ptr new_child) const {
    auto result = std::make_shared<SortAggregateExec>(required_, streaming_, partitions_, groups_, std::move(expressions),
        attributes_, offset_, results_, std::move(new_child), alias_projection_options());
    result->copy_tags_from(*this);
    return result;
}
SparkPlan::Ptr SortAggregateExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("SortAggregate requires one child");
    return std::make_shared<SortAggregateExec>(required_, streaming_, partitions_, groups_, aggregates_, attributes_, offset_, results_,
        children[0], alias_projection_options());
}
SparkPlan::Ptr SortAggregateExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto required = rewrite.rewrite(required_);
    auto groups = rewrite.rewrite(groups_);
    auto aggregates = rewrite.rewrite(aggregates_);
    auto attributes = rewrite.rewrite(attributes_);
    auto results = rewrite.rewrite(results_);
    rewrite.require_consumed();
    return std::make_shared<SortAggregateExec>(required, streaming_, partitions_, groups, aggregates, attributes, offset_, results,
        child(), alias_projection_options());
}
bool SortAggregateExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const SortAggregateExec &>(plan);
    if (required_.has_value() != other.required_.has_value() || streaming_ != other.streaming_ || partitions_ != other.partitions_ ||
        offset_ != other.offset_ || alias_projection_options().candidate_limit != other.alias_projection_options().candidate_limit ||
        alias_projection_options().empty_to_null_ordering_compatible != other.alias_projection_options().empty_to_null_ordering_compatible) return false;
    // Preserve constructor sequence boundaries even when one expression field is empty.
    if ((required_ ? required_->size() : 0) != (other.required_ ? other.required_->size() : 0) || groups_.size() != other.groups_.size() ||
        aggregates_.size() != other.aggregates_.size() || attributes_.size() != other.attributes_.size() || results_.size() != other.results_.size()) return false;
    const auto ours = expression_arguments(), theirs = other.expression_arguments();
    for (size_t index = 0; index < ours.size(); ++index) if (!ours[index]->fast_equals(*theirs[index])) return false;
    return true;
}
size_t SortAggregateExec::parameter_hash() const {
    size_t hash = static_cast<size_t>(streaming_) + 31 * static_cast<size_t>(offset_);
    auto append = [&](size_t value) { hash = hash * 31U + value; };
    append(required_.has_value()); append(partitions_ ? std::hash<int32_t>{}(*partitions_) : 0);
    append(groups_.size()); append(aggregates_.size()); append(attributes_.size()); append(results_.size());
    append(static_cast<size_t>(alias_projection_options().candidate_limit)); append(alias_projection_options().empty_to_null_ordering_compatible);
    for (const auto &expr : expression_arguments()) append(expr->hash_code());
    return hash;
}
namespace {
std::string expression_list(const SparkPlan::Expressions &expressions, size_t max_fields) {
    std::string result = "[";
    const auto limit = std::min(max_fields, expressions.size());
    for (size_t i = 0; i < limit; ++i) {
        if (i) result += ", ";
        result += expressions[i]->simple_string(max_fields);
    }
    if (limit < expressions.size()) result += (limit ? ", " : "") + std::string("... ") +
        std::to_string(expressions.size() - limit) + " more fields";
    return result + ']';
}
}
std::string SortAggregateExec::arg_string(size_t max_fields) const {
    return "key=" + expression_list(as_expressions(groups_), max_fields) +
        ", functions=" + expression_list(as_expressions(aggregates_), max_fields);
}
std::string SortAggregateExec::simple_string(size_t max_fields) const { return "SortAggregate(" + arg_string(max_fields) + ')'; }
std::string SortAggregateExec::verbose_string(size_t max_fields) const {
    return "SortAggregate(" + arg_string(max_fields) + ", output=" + expression_list(as_expressions(output()), max_fields) + ')';
}
catalyst::AnyTreeNode::JsonFields SortAggregateExec::json_fields() const {
    return {{"isStreaming", streaming_ ? "true" : "false"},
        {"numShufflePartitions", partitions_ ? std::to_string(*partitions_) : "null"},
        {"initialInputBufferOffset", std::to_string(offset_)}};
}
SparkPlan::BatchRDDPtr SortAggregateExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->sort_aggregate(std::dynamic_pointer_cast<const SortAggregateExec>(self()), child()->execute());
    if (!result) throw std::logic_error("SortAggregate RDD backend returned null");
    return result;
}
std::shared_ptr<const SortAggregateExec> detail::make_sort_aggregate(std::optional<SparkPlan::Expressions> required,
    bool streaming, std::optional<int32_t> partitions, std::vector<std::shared_ptr<const catalyst::NamedExpression>> groups,
    std::vector<std::shared_ptr<const catalyst::AggregateExpression>> aggregates, SparkPlan::Attributes attributes,
    int32_t offset, std::vector<std::shared_ptr<const catalyst::NamedExpression>> results, SparkPlan::Ptr child,
    catalyst::AliasProjectionOptions options) {
    return std::make_shared<SortAggregateExec>(std::move(required), streaming, partitions, std::move(groups), std::move(aggregates),
        std::move(attributes), offset, std::move(results), std::move(child), options);
}
} // namespace cspark::execution::aggregate
