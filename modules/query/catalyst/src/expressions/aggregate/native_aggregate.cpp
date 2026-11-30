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
#include "lemo/catalyst/expressions/aggregate/native_aggregate.hpp"
namespace lemo::catalyst {
namespace {
AggregateFunction::BufferAttributes state_attribute(const PlanningBorrow<const NativeAggregateDefinition> &definition) {
    if (!definition || !definition->state_type().IsAggregateState())
        throw std::invalid_argument("NativeAggregateFunction requires an exported native state definition");
    auto access = execution::CurrentAccess::get();
    return {NodeFactory<AttributeReference>::make(access, "state", definition->state_type(), true, Metadata{}, ExprId::new_expr_id(),
        std::vector<std::string>{}, TypeAnnotationsPtr{})};
}
}
NativeAggregateFunction::GCArgs NativeAggregateFunction::prepare(PlanningOwnerAccess &access, Children children,
        PlanningBorrow<const NativeAggregateDefinition> definition) {
    auto origin = capture_origin();
    auto buffers = state_attribute(definition);
    auto input_buffers = state_attribute(definition);
    for (const auto &child : children) if (!child) throw std::invalid_argument("null native aggregate argument");
    auto stored_children = FieldCodec<Children>::store(access, children);
    auto stored_definition = access.member(definition);
    auto stored_buffers = FieldCodec<BufferAttributes>::store(access, buffers);
    auto stored_input_buffers = FieldCodec<BufferAttributes>::store(access, input_buffers);
    return {std::move(origin), Fields(std::make_tuple(std::move(stored_children), stored_definition, std::move(stored_buffers), std::move(stored_input_buffers)))};
}
NativeAggregateFunction::NativeAggregateFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : AggregateFunction(access, std::move(args.origin)), fields_(std::move(args.fields)) {}

bool NativeAggregateFunction::binding_matches_input() const {
    const auto &types = definition()->argument_types();
    if (children().size() != types.size()) return false;
    for (size_t index = 0; index < types.size(); ++index)
        if (!children()[index]->resolved() || !children()[index]->data_type().EqualsIncludingCollation(types[index].native_type) ||
            !same_type_annotations(children()[index]->type_annotations(), types[index].annotations)) return false;
    return true;
}
TypeCheckResult NativeAggregateFunction::check_input_data_types() const {
    if (binding_matches_input()) return {};
    return {TypeCheckResult::Kind::Failure, "Native aggregate arguments require rebinding", {}};
}
void NativeAggregateFunction::require_binding() const {
    if (!binding_matches_input()) throw std::logic_error("Native aggregate arguments require rebinding");
}
duckdb::LogicalType NativeAggregateFunction::agg_buffer_schema() const {
    require_binding(); return duckdb::LogicalType::STRUCT({{"state", definition()->state_type()}});
}
AggregateFunction::BufferAttributes NativeAggregateFunction::agg_buffer_attributes() const { require_binding(); auto access = execution::CurrentAccess::get(); return FieldRead<StoredBuffers>::read(access, fields_.get<2>()); }
AggregateFunction::BufferAttributes NativeAggregateFunction::input_agg_buffer_attributes() const { require_binding(); auto access = execution::CurrentAccess::get(); return FieldRead<StoredBuffers>::read(access, fields_.get<3>()); }
std::string NativeAggregateFunction::arg_string(int32_t max_fields) const {
    std::string result;
    for (size_t index = 0; index < std::min(lemo::catalyst::diagnostic_field_count(max_fields), children().size()); ++index) {
        if (index) result += ", ";
        result += children()[index]->simple_string(max_fields);
    }
    return result;
}
AnyTreeNode::JsonFields NativeAggregateFunction::json_fields() const {
    return {{"nativeFunction", quote_json(definition()->name())}, {"orderDependent", order_dependent() ? "true" : "false"}};
}
bool NativeAggregateFunction::same_parameters(const Expression &other) const {
    return definition()->equals(*static_cast<const NativeAggregateFunction &>(other).definition());
}
Expression::Ptr NativeAggregateFunction::copy_with_children(Children children) const {
    // Source function copies have fresh buffer identities. The frozen native
    // definition remains reusable only while its argument contract matches.
    auto access = execution::CurrentAccess::get();
    return NodeFactory<NativeAggregateFunction>::make(access, std::move(children), definition());
}
} // namespace lemo::catalyst
