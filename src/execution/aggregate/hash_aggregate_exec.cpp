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
#include "cspark/execution/aggregate/hash_aggregate_exec.hpp"
#include "cspark/execution/spark_plan_rdd_backend.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
namespace cspark::execution::aggregate {
HashAggregateExec::HashAggregateExec(std::optional<Expressions> required, bool streaming,
    std::optional<int32_t> partitions, NamedList groups, AggregateList aggregates,
    Attributes attributes, int32_t offset, NamedList results, Ptr child, HashAggregateSupport support, catalyst::AliasProjectionOptions options)
    : Base(options, std::move(child)), required_(std::move(required)), streaming_(streaming), partitions_(partitions),
      groups_(std::move(groups)), aggregates_(std::move(aggregates)), attributes_(std::move(attributes)),
      offset_(offset), results_(std::move(results)), support_(std::move(support)) {
    std::vector<catalyst::AnnotatedType> group_types, buffers;
    for(const auto &group:groups_)group_types.emplace_back(group->data_type(),group->type_annotations());
    for(const auto &aggregate:aggregates_)for(const auto &buffer:aggregate->aggregate_function()->agg_buffer_attributes())
        buffers.emplace_back(buffer->data_type(),buffer->type_annotations());
    if(!support_.supported || support_.engine_build.empty() || support_.dialect<0 || support_.grouping_types!=group_types || support_.buffer_types!=buffers)
        throw std::invalid_argument("HashAggregate requires matching qualified native grouping/buffer support");
}
SparkPlan::Expressions HashAggregateExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(required_, groups_, aggregates_, attributes_, results_);
}
SparkPlan::Ptr HashAggregateExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("HashAggregate requires one child");
    return std::make_shared<HashAggregateExec>(required_, streaming_, partitions_, groups_, aggregates_, attributes_, offset_, results_,
        children[0], support_, alias_projection_options());
}
SparkPlan::Ptr HashAggregateExec::copy_with_expressions(Expressions expressions) const {
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto required = rewrite.rewrite(required_);
    auto groups = rewrite.rewrite(groups_);
    auto aggregates = rewrite.rewrite(aggregates_);
    auto attributes = rewrite.rewrite(attributes_);
    auto results = rewrite.rewrite(results_);
    rewrite.require_consumed();
    return std::make_shared<HashAggregateExec>(required, streaming_, partitions_, groups, aggregates, attributes, offset_, results,
        child(), support_, alias_projection_options());
}
bool HashAggregateExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const HashAggregateExec &>(plan);
    if (required_.has_value() != other.required_.has_value() || streaming_ != other.streaming_ || partitions_ != other.partitions_ ||
        offset_ != other.offset_ || !(support_ == other.support_) || alias_projection_options().candidate_limit != other.alias_projection_options().candidate_limit ||
        alias_projection_options().empty_to_null_ordering_compatible != other.alias_projection_options().empty_to_null_ordering_compatible) return false;
    // Preserve constructor sequence boundaries even when one expression field is empty.
    if ((required_ ? required_->size() : 0) != (other.required_ ? other.required_->size() : 0) || groups_.size() != other.groups_.size() ||
        aggregates_.size() != other.aggregates_.size() || attributes_.size() != other.attributes_.size() || results_.size() != other.results_.size()) return false;
    const auto ours = expression_arguments(), theirs = other.expression_arguments();
    for (size_t index = 0; index < ours.size(); ++index) if (!ours[index]->fast_equals(*theirs[index])) return false;
    return true;
}
size_t HashAggregateExec::parameter_hash() const {
    size_t hash = static_cast<size_t>(streaming_) + 31 * static_cast<size_t>(offset_);
    auto append = [&](size_t value) { hash = hash * 31U + value; };
    append(std::hash<std::string>{}(support_.engine_build)); append(static_cast<size_t>(support_.dialect));
    append(required_.has_value()); append(partitions_ ? std::hash<int32_t>{}(*partitions_) : 0);
    append(groups_.size()); append(aggregates_.size()); append(attributes_.size()); append(results_.size());
    append(static_cast<size_t>(alias_projection_options().candidate_limit)); append(alias_projection_options().empty_to_null_ordering_compatible);
    for (const auto &expr : expression_arguments()) append(expr->hash_code());
    return hash;
}
namespace {
std::string expression_list(const SparkPlan::Expressions &expressions,size_t fields){
    std::string result="[";const auto limit=std::min(fields,expressions.size());
    for(size_t i=0;i<limit;++i){if(i)result+=", ";result+=expressions[i]->simple_string(fields);}
    if(limit<expressions.size())result+=(limit?", ":"")+std::string("...");return result+"]";
}
}
std::string HashAggregateExec::arg_string(size_t fields) const {
    return "keys="+expression_list(as_expressions(groups_),fields)+", functions="+expression_list(as_expressions(aggregates_),fields);
}
std::string HashAggregateExec::simple_string(size_t fields) const {return "HashAggregate("+arg_string(fields)+")";}
std::string HashAggregateExec::verbose_string(size_t fields) const {
    return "HashAggregate("+arg_string(fields)+", output="+expression_list(as_expressions(output()),fields)+")";
}
catalyst::AnyTreeNode::JsonFields HashAggregateExec::json_fields() const {
    return {{"isStreaming",streaming_?"true":"false"},{"initialInputBufferOffset",std::to_string(offset_)},
        {"numShufflePartitions",partitions_?std::to_string(*partitions_):"null"},{"nativeBuild",quote_json(support_.engine_build)}};
}
SparkPlan::Attributes HashAggregateExec::all_attributes() const {
    auto result=child()->output();const auto &buffers=aggregate_buffer_attributes();result.insert(result.end(),buffers.begin(),buffers.end());
    result.insert(result.end(),attributes_.begin(),attributes_.end());
    for(const auto &aggregate:aggregates_){const auto input=aggregate->aggregate_function()->input_agg_buffer_attributes();result.insert(result.end(),input.begin(),input.end());}
    return result;
}
SparkPlan::BatchRDDPtr HashAggregateExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->hash_aggregate(std::dynamic_pointer_cast<const HashAggregateExec>(self()), child()->execute());
    if (!result) throw std::logic_error("HashAggregate RDD backend returned null");
    return result;
}
} // namespace cspark::execution::aggregate
