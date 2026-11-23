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
#include "cspark/catalyst/expressions/aggregate/native_aggregate.hpp"
namespace cspark::catalyst {
namespace {
AggregateFunction::BufferAttributes state_attribute(const std::shared_ptr<const NativeAggregateDefinition> &definition) {
    if (!definition || !definition->state_type().IsAggregateState())
        throw std::invalid_argument("NativeAggregateFunction requires an exported native state definition");
    return {std::make_shared<AttributeReference>("state", definition->state_type(), true, Metadata{}, ExprId::new_expr_id(),
        std::vector<std::string>{}, TypeAnnotationsPtr{})};
}
}
NativeAggregateFunction::NativeAggregateFunction(Children children, std::shared_ptr<const NativeAggregateDefinition> definition)
    : children_(std::move(children)), definition_(std::move(definition)), buffers_(state_attribute(definition_)),
      input_buffers_(state_attribute(definition_)) {
    for (const auto &child : children_) if (!child) throw std::invalid_argument("null native aggregate argument");
}
bool NativeAggregateFunction::binding_matches_input() const {
    const auto &types = definition_->argument_types();
    if (children_.size() != types.size()) return false;
    for (size_t index = 0; index < types.size(); ++index)
        if (!children_[index]->resolved() || !children_[index]->data_type().EqualsIncludingCollation(types[index].native_type) ||
            !same_type_annotations(children_[index]->type_annotations(), types[index].annotations)) return false;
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
    require_binding(); return duckdb::LogicalType::STRUCT({{"state", definition_->state_type()}});
}
AggregateFunction::BufferAttributes NativeAggregateFunction::agg_buffer_attributes() const { require_binding(); return buffers_; }
AggregateFunction::BufferAttributes NativeAggregateFunction::input_agg_buffer_attributes() const { require_binding(); return input_buffers_; }
std::string NativeAggregateFunction::arg_string(size_t max_fields) const {
    std::string result;
    for (size_t index = 0; index < std::min(max_fields, children_.size()); ++index) {
        if (index) result += ", ";
        result += children_[index]->simple_string(max_fields);
    }
    return result;
}
AnyTreeNode::JsonFields NativeAggregateFunction::json_fields() const {
    return {{"nativeFunction", quote_json(definition_->name())}, {"orderDependent", order_dependent() ? "true" : "false"}};
}
bool NativeAggregateFunction::same_parameters(const Expression &other) const {
    return definition_->equals(*static_cast<const NativeAggregateFunction &>(other).definition_);
}
Expression::Ptr NativeAggregateFunction::copy_with_children(Children children) const {
    // Source function copies have fresh buffer identities. The frozen native
    // definition remains reusable only while its argument contract matches.
    return std::make_shared<NativeAggregateFunction>(std::move(children), definition_);
}
} // namespace cspark::catalyst
