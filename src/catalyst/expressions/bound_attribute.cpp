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
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include <limits>
#include "cspark/catalyst/expressions/metadata_attribute.hpp"

namespace cspark::catalyst {
FrameLocal<AttributeSeqStored> AttributeSeq::prepare_local(std::vector<AttributePtr> attributes) {
    auto access = execution::CurrentAccess::get();
    if (attributes.size() > static_cast<size_t>(std::numeric_limits<int32_t>::max()))
        throw std::invalid_argument("AttributeSeq exceeds ordinal range");
    std::vector<cppgc::Member<const Attribute>> members;
    members.reserve(attributes.size());
    bool short_qualifiers = true;
    for (const auto &attribute : attributes) {
        if (!attribute) throw std::invalid_argument("null AttributeSeq input");
        short_qualifiers &= attribute->qualifier().size() <= 3;
        members.push_back(access.member(attribute));
    }
    AttributeSeqStored prepared(std::move(members));
    prepared.fields_.get<6>() = short_qualifiers;
    return FrameLocal<AttributeSeqStored>::load(access, prepared);
}
AttributeSeq::AttributeSeq(std::vector<AttributePtr> attributes) : local_(prepare_local(std::move(attributes))) {}
std::vector<AttributePtr> AttributeSeq::attrs() const {
    auto access = execution::CurrentAccess::get();
    return FieldRead<std::vector<cppgc::Member<const Attribute>>>::read(access, stored(access).fields_.get<0>());
}
AttributePtr AttributeSeq::operator[](size_t ordinal) const {
    auto access = execution::CurrentAccess::get();
    return access.local(stored(access).fields_.get<0>().at(ordinal));
}
size_t AttributeSeq::size() const {
    auto access = execution::CurrentAccess::get();
    return stored(access).fields_.get<0>().size();
}
int32_t AttributeSeq::index_of(const ExprId &id) const {
    auto access = execution::CurrentAccess::get();
    const auto &value = stored(access);
    std::call_once(value.index_once_, [&] {
        const auto attributes = attrs();
        for (size_t i = 0; i < attributes.size(); ++i) value.fields_.get<5>().emplace(attributes[i]->expr_id(), static_cast<int32_t>(i));
    });
    const auto found = value.fields_.get<5>().find(id);
    return found == value.fields_.get<5>().end() ? -1 : found->second;
}
BoundReference::Prepared BoundReference::prepare(PlanningOwnerAccess &access, int32_t ordinal,
        duckdb::LogicalType type, bool nullable, std::optional<TypeAnnotationsPtr> annotations) {
    auto origin = capture_origin();
    auto children = LeafLike<Expression>::prepare_children(access, Children{});
    auto prepared_annotations = annotations ? *annotations : TypeAnnotations::native_empty(type);
    validate_type_annotations(type, prepared_annotations);
    return {{std::move(origin), std::move(children), Fields(std::make_tuple(ordinal,
        qualify_native(std::move(type)), nullable, qualify_native(std::move(prepared_annotations))))}};
}
BoundReference::BoundReference(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
    : LeafExpression(access, std::move(prepared.origin), std::move(prepared.children)), fields_(std::move(prepared.fields)) {
    static_assert(std::is_nothrow_move_constructible_v<Fields>);
}
std::string BoundReference::simple_string(size_t) const { return "input[" + std::to_string(stored_ordinal()) + ", " + stored_type().ToString() + ", " + (stored_nullable() ? "true" : "false") + ']'; }
std::string BoundReference::arg_string(size_t) const { return simple_string(); }
std::string BoundReference::code_arguments() const { return std::to_string(stored_ordinal()) + ", " + quote_json(stored_type().ToString()) + ", " + (stored_nullable() ? "true" : "false"); }
AnyTreeNode::JsonFields BoundReference::json_fields() const { return {{"ordinal", std::to_string(stored_ordinal())}, {"dataType", quote_json(stored_type().ToString())}, {"nullable", stored_nullable() ? "true" : "false"}}; }
bool BoundReference::same_parameters(const Expression &other) const {
    const auto &right = static_cast<const BoundReference &>(other);
    return stored_ordinal() == right.stored_ordinal() && stored_type().EqualsIncludingCollation(right.stored_type()) && stored_nullable() == right.stored_nullable() && same_type_annotations(stored_annotations(), right.stored_annotations());
}
size_t BoundReference::parameter_hash() const { return static_cast<size_t>(stored_type().Hash()) ^ (std::hash<int32_t>{}(stored_ordinal()) << 1) ^ static_cast<size_t>(stored_nullable()) ^ type_annotations_hash(stored_annotations()); }
Expression::Ptr BoundReference::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("BoundReference leaf arity");
    auto access = execution::CurrentAccess::get();
    return access.cast<const Expression>(NodeFactory<BoundReference>::make(access, stored_ordinal(), stored_type(), stored_nullable(), stored_annotations()));
}
Expression::Ptr BindReferences::bind_reference(const Expression::Ptr &expression, const AttributeSeq &input, bool allow_failures) {
    if (!expression) throw std::invalid_argument("null expression to BindReferences");
    return expression->transform([&](const Expression::Ptr &node) -> std::optional<Expression::Ptr> {
        auto access = execution::CurrentAccess::get();
        auto attribute = access.cast<const AttributeReference>(node);
        if (!attribute) return {};
        const auto ordinal = input.index_of(attribute->expr_id());
        if (ordinal < 0) {
            if (allow_failures) return {};
            throw std::runtime_error("Couldn't find " + attribute->simple_string() + " in BindReferences input");
        }
        return access.cast<const Expression>(NodeFactory<BoundReference>::make(access, ordinal, attribute->data_type(), input[static_cast<size_t>(ordinal)]->nullable(), attribute->type_annotations()));
    });
}
std::vector<Expression::Ptr> BindReferences::bind_references(const std::vector<Expression::Ptr> &expressions, const AttributeSeq &input) {
    std::vector<Expression::Ptr> result;
    for (const auto &expression : expressions) result.push_back(bind_reference(expression, input));
    return result;
}
} // namespace cspark::catalyst
