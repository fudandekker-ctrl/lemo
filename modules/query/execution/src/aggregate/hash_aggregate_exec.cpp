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
#include "lemo/execution/aggregate/hash_aggregate_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::execution::aggregate {
HashAggregateExec::Prepared HashAggregateExec::prepare(PlanningOwnerAccess &access,
        std::optional<Expressions> required, bool streaming, std::optional<int32_t> partitions,
        NamedList groups, AggregateList aggregates, Attributes attributes, int32_t offset,
        NamedList results, Ptr child, HashAggregateSupport support, catalyst::AliasProjectionOptions options, bool require_all) {
    std::vector<catalyst::AnnotatedType> group_types, buffers;
    for (auto group : groups) group_types.emplace_back(group->data_type(), group->type_annotations());
    for (auto aggregate : aggregates) for (auto buffer : aggregate->aggregate_function()->agg_buffer_attributes())
        buffers.emplace_back(buffer->data_type(), buffer->type_annotations());
    if (!support.supported || support.engine_build.empty() || support.dialect < 0 ||
            support.grouping_types != group_types || support.buffer_types != buffers)
        throw std::invalid_argument("HashAggregate requires matching qualified native grouping/buffer support");
    std::optional<StoredExpressions> stored_required;
    if (required) stored_required = store_sequence(access, *required);
    return {{prepare_base(access, options, std::move(child)),
        {std::move(stored_required), streaming, partitions, store_sequence(access, groups),
         store_sequence(access, aggregates), store_sequence(access, attributes), offset,
         store_sequence(access, results), catalyst::qualify_native(std::move(support)), require_all}}};
}
HashAggregateExec::HashAggregateExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : Base(access, std::move(args.base)), fields_(std::make_tuple(std::move(args.fields))) {}
SparkPlan::Expressions HashAggregateExec::expression_arguments() const {
    return catalyst::collect_expression_arguments(required_child_distribution_expressions(), grouping_expressions(), aggregate_expressions(), aggregate_attributes(), result_expressions());
}
SparkPlan::Ptr HashAggregateExec::copy_with_children(Children children) const {
    auto access = catalyst::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("HashAggregate requires one child");
    return catalyst::NodeFactory<HashAggregateExec>::make(access, required_child_distribution_expressions(), is_streaming(), num_shuffle_partitions(), grouping_expressions(), aggregate_expressions(), aggregate_attributes(), initial_input_buffer_offset(), result_expressions(),
        children[0], native_support(), alias_projection_options(), require_all_cluster_keys_for_distribution());
}
SparkPlan::Ptr HashAggregateExec::copy_with_expressions(Expressions expressions) const {
    auto access = catalyst::CurrentAccess::get();
    catalyst::ExpressionFieldRewriter rewrite(expressions);
    auto required = rewrite.rewrite(required_child_distribution_expressions());
    auto groups = rewrite.rewrite(grouping_expressions());
    auto aggregates = rewrite.rewrite(aggregate_expressions());
    auto attributes = rewrite.rewrite(aggregate_attributes());
    auto results = rewrite.rewrite(result_expressions());
    rewrite.require_consumed();
    return catalyst::NodeFactory<HashAggregateExec>::make(access, required, is_streaming(), num_shuffle_partitions(), groups, aggregates, attributes, initial_input_buffer_offset(), results,
        child(), native_support(), alias_projection_options(), require_all_cluster_keys_for_distribution());
}
bool HashAggregateExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const HashAggregateExec &>(plan);
    if(require_all_cluster_keys_for_distribution()!=other.require_all_cluster_keys_for_distribution())return false;
    if (required_child_distribution_expressions().has_value() != other.required_child_distribution_expressions().has_value() || is_streaming() != other.is_streaming() || num_shuffle_partitions() != other.num_shuffle_partitions() ||
        initial_input_buffer_offset() != other.initial_input_buffer_offset() || !(native_support() == other.native_support()) || alias_projection_options().candidate_limit != other.alias_projection_options().candidate_limit ||
        alias_projection_options().empty_to_null_ordering_compatible != other.alias_projection_options().empty_to_null_ordering_compatible) return false;
    // Preserve constructor sequence boundaries even when one expression field is empty.
    if ((required_child_distribution_expressions() ? required_child_distribution_expressions()->size() : 0) != (other.required_child_distribution_expressions() ? other.required_child_distribution_expressions()->size() : 0) || grouping_expressions().size() != other.grouping_expressions().size() ||
        aggregate_expressions().size() != other.aggregate_expressions().size() || aggregate_attributes().size() != other.aggregate_attributes().size() || result_expressions().size() != other.result_expressions().size()) return false;
    const auto ours = expression_arguments(), theirs = other.expression_arguments();
    for (size_t index = 0; index < ours.size(); ++index) if (!ours[index]->fast_equals(*theirs[index])) return false;
    return true;
}
size_t HashAggregateExec::parameter_hash() const {
    size_t hash = static_cast<size_t>(is_streaming()) + 31 * static_cast<size_t>(initial_input_buffer_offset());
    auto append = [&](size_t value) { hash = hash * 31U + value; };
    append(std::hash<std::string>{}(native_support().binding_environment));
    append(std::hash<std::string>{}(native_support().engine_build)); append(static_cast<size_t>(native_support().dialect));
    append(required_child_distribution_expressions().has_value()); append(num_shuffle_partitions() ? std::hash<int32_t>{}(*num_shuffle_partitions()) : 0);
    append(grouping_expressions().size()); append(aggregate_expressions().size()); append(aggregate_attributes().size()); append(result_expressions().size());
    append(static_cast<size_t>(alias_projection_options().candidate_limit)); append(alias_projection_options().empty_to_null_ordering_compatible);
    append(require_all_cluster_keys_for_distribution());
    for (const auto &expr : expression_arguments()) append(expr->hash_code());
    return hash;
}
namespace {
std::string expression_list(const SparkPlan::Expressions &expressions,int32_t fields){
    std::string result="[";const auto limit=std::min(lemo::catalyst::diagnostic_field_count(fields),expressions.size());
    for(size_t i=0;i<limit;++i){if(i)result+=", ";result+=expressions[i]->simple_string(fields);}
    if(limit<expressions.size())result+=(limit?", ":"")+std::string("...");return result+"]";
}
}
std::string HashAggregateExec::arg_string(int32_t fields) const {
    return "keys="+expression_list(as_expressions(grouping_expressions()),fields)+", functions="+expression_list(as_expressions(aggregate_expressions()),fields);
}
std::string HashAggregateExec::simple_string(int32_t fields) const {return "HashAggregate("+arg_string(fields)+")";}
std::string HashAggregateExec::verbose_string(int32_t fields) const {
    return "HashAggregate("+arg_string(fields)+", output="+expression_list(as_expressions(output()),fields)+")";
}
catalyst::AnyTreeNode::JsonFields HashAggregateExec::json_fields() const {
    return {{"isStreaming",is_streaming()?"true":"false"},{"initialInputBufferOffset",std::to_string(initial_input_buffer_offset())},
        {"numShufflePartitions",num_shuffle_partitions()?std::to_string(*num_shuffle_partitions()):"null"},{"nativeBuild",quote_json(native_support().engine_build)}};
}
SparkPlan::Attributes HashAggregateExec::all_attributes() const {
    auto result=child()->output();const auto &buffers=aggregate_buffer_attributes();result.insert(result.end(),buffers.begin(),buffers.end());
    const auto attributes = aggregate_attributes();
    result.insert(result.end(), attributes.begin(), attributes.end());
    for(const auto &aggregate:aggregate_expressions()){const auto input=aggregate->aggregate_function()->input_agg_buffer_attributes();result.insert(result.end(),input.begin(),input.end());}
    return result;
}
PlanningRDD::Ptr HashAggregateExec::do_execute() const {
    auto backend = rdd_backend();
    auto result = backend->hash_aggregate(catalyst::CurrentAccess::get().cast<const HashAggregateExec>(self()), child()->execute());
    if (!result) throw std::logic_error("HashAggregate RDD backend returned null");
    return result;
}
} // namespace lemo::execution::aggregate
