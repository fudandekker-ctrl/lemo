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
#include "cspark/catalyst/expressions/named_expression.hpp"
#include "cspark/catalyst/expressions/attribute_set.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"

namespace cspark::catalyst {
namespace {
size_t combine(size_t a, size_t b) { return a ^ (b + (a << 6) + (a >> 2)); }
size_t strings_hash(const std::vector<std::string> &parts) {
    size_t hash = 0;
    for (const auto &part : parts) hash = combine(hash, std::hash<std::string>{}(part));
    return hash;
}
std::string quote_identifier(const std::string &name) {
    const auto letter = [](unsigned char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'; };
    bool valid = !name.empty() && letter(static_cast<unsigned char>(name[0]));
    for (unsigned char c : name) valid &= letter(c) || (c >= '0' && c <= '9');
    if (valid) return name;
    std::string output = "`";
    for (char c : name) { output += c; if (c == '`') output += c; }
    return output + '`';
}
std::string qualified(const std::vector<std::string> &parts, const std::string &name) {
    std::string output;
    for (const auto &part : parts) output += quote_identifier(part) + '.';
    return output + quote_identifier(name);
}
std::string unresolved_name(const std::vector<std::string> &parts) {
    std::string output;
    for (const auto &part : parts) {
        if (!output.empty()) output += '.';
        output += part.find('.') == std::string::npos ? part : "`" + part + "`";
    }
    return output;
}
}
std::string NamedExpression::qualified_name() const { return qualified(qualifier(), name()); }
AttributePtr Attribute::to_attribute() const {
    auto access = execution::CurrentAccess::get();
    return access.cast<const Attribute>(self());
}
AttributeSet Attribute::references() const { return AttributeSet(to_attribute()); }
AttributeReference::Prepared AttributeReference::prepare(PlanningOwnerAccess &, std::string name, duckdb::LogicalType type,
        bool nullable, Metadata metadata, ExprId id, std::vector<std::string> qualifier,
        std::optional<TypeAnnotationsPtr> annotations) {
    auto origin = capture_origin();
    auto prepared_annotations = annotations ? *annotations : TypeAnnotations::native_empty(type);
    validate_type_annotations(type, prepared_annotations);
    return {{std::move(origin), Fields(std::make_tuple(std::move(name), qualify_native(std::move(type)),
        qualify_native(std::move(prepared_annotations)), nullable, qualify_native(std::move(metadata)),
        id, std::move(qualifier)))}};
}
AttributeReference::AttributeReference(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
    : Attribute(access, std::move(prepared.origin)), fields_(std::move(prepared.fields)) {
    static_assert(std::is_nothrow_move_constructible_v<Fields>);
}
bool AttributeReference::same_parameters(const Expression &expression) const {
    const auto &other = dynamic_cast<const AttributeReference &>(expression);
    return stored_name() == other.stored_name() && stored_type().EqualsIncludingCollation(other.stored_type()) && same_type_annotations(stored_annotations(), other.stored_annotations()) && stored_nullable() == other.stored_nullable() &&
        stored_metadata() == other.stored_metadata() && stored_id() == other.stored_id() && stored_qualifier() == other.stored_qualifier();
}
size_t AttributeReference::parameter_hash() const {
    auto hash = combine(std::hash<std::string>{}(stored_name()), stored_type().Hash());
    hash = combine(hash, type_annotations_hash(stored_annotations())); hash = combine(hash, stored_nullable()); hash = combine(hash, stored_metadata().hash_code());
    return combine(combine(hash, stored_id().hash_code()), strings_hash(stored_qualifier()));
}
Expression::Ptr AttributeReference::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("AttributeReference arity");
    return access.cast<const Expression>(NodeFactory<AttributeReference>::make(access, stored_name(), stored_type(), stored_nullable(), stored_metadata(), stored_id(), stored_qualifier(), stored_annotations()));
}
Expression::Ptr AttributeReference::compute_canonicalized() const {
    auto access = execution::CurrentAccess::get();
    return access.cast<const Expression>(NodeFactory<AttributeReference>::make(access, "none", stored_type(), true, Metadata{}, stored_id(), std::vector<std::string>{}, stored_annotations()));
}
NamedExpressionPtr AttributeReference::new_instance() const {
    auto access = execution::CurrentAccess::get();
    return access.cast<const NamedExpression>(NodeFactory<AttributeReference>::make(access, stored_name(), stored_type(), stored_nullable(), stored_metadata(), ExprId::new_expr_id(), stored_qualifier(), stored_annotations()));
}
AttributePtr AttributeReference::with_nullability(bool nullable) const {
    auto access = execution::CurrentAccess::get();
    return nullable == stored_nullable() ? to_attribute() : access.cast<const Attribute>(NodeFactory<AttributeReference>::make(access, stored_name(), stored_type(), nullable, stored_metadata(), stored_id(), stored_qualifier(), stored_annotations()));
}
AttributePtr AttributeReference::with_name(std::string name) const {
    auto access = execution::CurrentAccess::get();
    return name == stored_name() ? to_attribute() : access.cast<const Attribute>(NodeFactory<AttributeReference>::make(access, std::move(name), stored_type(), stored_nullable(), stored_metadata(), stored_id(), stored_qualifier(), stored_annotations()));
}
AttributePtr AttributeReference::with_qualifier(std::vector<std::string> qualifier) const {
    auto access = execution::CurrentAccess::get();
    return qualifier == stored_qualifier() ? to_attribute() : access.cast<const Attribute>(NodeFactory<AttributeReference>::make(access, stored_name(), stored_type(), stored_nullable(), stored_metadata(), stored_id(), std::move(qualifier), stored_annotations()));
}
AttributePtr AttributeReference::with_metadata(Metadata metadata) const {
    auto access = execution::CurrentAccess::get();
    return access.cast<const Attribute>(NodeFactory<AttributeReference>::make(access, stored_name(), stored_type(), stored_nullable(), std::move(metadata), stored_id(), stored_qualifier(), stored_annotations()));
}
AttributePtr AttributeReference::with_expr_id(ExprId id) const {
    auto access = execution::CurrentAccess::get();
    return id == stored_id() ? to_attribute() : access.cast<const Attribute>(NodeFactory<AttributeReference>::make(access, stored_name(), stored_type(), stored_nullable(), stored_metadata(), id, stored_qualifier(), stored_annotations()));
}
AttributePtr AttributeReference::with_data_type(duckdb::LogicalType type) const {
    auto access = execution::CurrentAccess::get();
    auto annotations = stored_type().EqualsIncludingCollation(type) ? stored_annotations() : TypeAnnotationsPtr{};
    return access.cast<const Attribute>(NodeFactory<AttributeReference>::make(access, stored_name(), std::move(type), stored_nullable(), stored_metadata(), stored_id(), stored_qualifier(), std::move(annotations)));
}
AttributePtr AttributeReference::with_type_annotations(TypeAnnotationsPtr annotations) const {
    auto access = execution::CurrentAccess::get();
    return access.cast<const Attribute>(NodeFactory<AttributeReference>::make(access, stored_name(), stored_type(), stored_nullable(), stored_metadata(), stored_id(), stored_qualifier(), std::move(annotations)));
}
std::string AttributeReference::arg_string(size_t) const { return stored_name() + '#' + std::to_string(stored_id().id) + ": " + stored_type().ToString(); }
std::string AttributeReference::code_arguments() const { return quote_json(stored_name()) + "," + quote_json(stored_type().ToString()); }
AnyTreeNode::JsonFields AttributeReference::json_fields() const {
    return {{"name", quote_json(stored_name())}, {"dataType", quote_json(stored_type().ToString())}, {"nullable", stored_nullable() ? "true" : "false"}, {"exprId", std::to_string(stored_id().id)}};
}
Alias::Prepared Alias::prepare(PlanningOwnerAccess &access, Ptr child, std::string name, ExprId id,
        std::vector<std::string> qualifier, std::optional<Metadata> explicit_metadata,
        std::vector<std::string> non_inheritable_metadata_keys) {
    auto origin = capture_origin();
    std::vector<cppgc::Member<const Expression>> children;
    children.reserve(1);
    if (!child) throw std::invalid_argument("null Alias child");
    children.push_back(access.member(child));
    std::optional<QualifiedNative<Metadata>> metadata;
    if (explicit_metadata) metadata.emplace(qualify_native(std::move(*explicit_metadata)));
    return {{std::move(origin), Fields(std::make_tuple(std::move(children), std::move(name), id, std::move(qualifier),
        std::move(metadata), std::move(non_inheritable_metadata_keys)))}};
}
Alias::Alias(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
    : NamedExpression(access, std::move(prepared.origin)), fields_(std::move(prepared.fields)) {
    static_assert(std::is_nothrow_move_constructible_v<Fields>);
}
PlanningChildrenView<const Expression> Alias::children() const { return member_view(fields_.get<0>()); }
Expression::Ptr Alias::child() const {
    auto access = execution::CurrentAccess::get();
    return access.local(fields_.get<0>().at(0));
}
std::optional<Metadata> Alias::stored_explicit_metadata() const {
    const auto &value = fields_.get<4>();
    return value ? std::optional<Metadata>(value->get()) : std::nullopt;
}
bool Alias::resolved() const { return Expression::resolved() && !dynamic_cast<const Generator *>(&*child()); }
Metadata Alias::metadata() const {
    if (stored_explicit_metadata()) return *stored_explicit_metadata();
    if (const auto *named = dynamic_cast<const NamedExpression *>(&*child())) return named->metadata().without(stored_non_inheritable_metadata_keys());
    if (const auto *field = dynamic_cast<const GetStructField *>(&*child())) return field->metadata().without(stored_non_inheritable_metadata_keys());
    return {};
}
AttributePtr Alias::to_attribute() const {
    auto access = execution::CurrentAccess::get();
    if (!resolved()) return access.cast<const Attribute>(UnresolvedAttribute::quoted(stored_name()));
    return access.cast<const Attribute>(NodeFactory<AttributeReference>::make(access, stored_name(), child()->data_type(), child()->nullable(), metadata(), stored_id(), stored_qualifier(), child()->type_annotations()));
}
NamedExpressionPtr Alias::new_instance() const {
    auto access = execution::CurrentAccess::get();
    return access.cast<const NamedExpression>(NodeFactory<Alias>::make(access, child(), stored_name(), ExprId::new_expr_id(), stored_qualifier(), stored_explicit_metadata(), stored_non_inheritable_metadata_keys()));
}
NamedExpressionPtr Alias::with_name(std::string name) const {
    auto access = execution::CurrentAccess::get();
    return access.cast<const NamedExpression>(NodeFactory<Alias>::make(access, child(), std::move(name), stored_id(), stored_qualifier(), stored_explicit_metadata(), stored_non_inheritable_metadata_keys()));
}
bool Alias::same_parameters(const Expression &expression) const {
    const auto &other = dynamic_cast<const Alias &>(expression);
    return stored_name() == other.stored_name() && stored_id() == other.stored_id() && stored_qualifier() == other.stored_qualifier() &&
        stored_explicit_metadata() == other.stored_explicit_metadata() && stored_non_inheritable_metadata_keys() == other.stored_non_inheritable_metadata_keys();
}
size_t Alias::parameter_hash() const {
    auto hash = combine(std::hash<std::string>{}(stored_name()), stored_id().hash_code());
    hash = combine(hash, strings_hash(stored_qualifier()));
    return combine(hash, stored_explicit_metadata() ? stored_explicit_metadata()->hash_code() : 0);
}
Expression::Ptr Alias::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 1) throw std::invalid_argument("Alias arity");
    return access.cast<const Expression>(NodeFactory<Alias>::make(access, children[0], stored_name(), stored_id(), stored_qualifier(), stored_explicit_metadata(), stored_non_inheritable_metadata_keys()));
}
std::string Alias::arg_string(size_t) const { return stored_name() + '#' + std::to_string(stored_id().id); }
std::string Alias::code_arguments() const { return child()->as_code() + ',' + quote_json(stored_name()); }
AnyTreeNode::JsonFields Alias::json_fields() const { return {{"child", "0"}, {"name", quote_json(stored_name())}, {"exprId", std::to_string(stored_id().id)}}; }
std::string Alias::sql() const { return child()->sql() + " AS " + qualified_name(); }

UnresolvedAttribute::Prepared UnresolvedAttribute::prepare(PlanningOwnerAccess &, std::vector<std::string> name_parts) {
    auto origin = capture_origin();
    auto name = unresolved_name(name_parts);
    return {{std::move(origin), Fields(std::make_tuple(std::move(name_parts), std::move(name)))}};
}
UnresolvedAttribute::UnresolvedAttribute(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
    : Attribute(access, std::move(prepared.origin)), fields_(std::move(prepared.fields)) {
    static_assert(std::is_nothrow_move_constructible_v<Fields>);
}
ExprId UnresolvedAttribute::expr_id() const { throw std::logic_error("unresolved attribute: exprId"); }
duckdb::LogicalType UnresolvedAttribute::data_type() const { throw std::logic_error("unresolved attribute: dataType"); }
bool UnresolvedAttribute::nullable() const { throw std::logic_error("unresolved attribute: nullable"); }
const std::vector<std::string> &UnresolvedAttribute::qualifier() const { throw std::logic_error("unresolved attribute: qualifier"); }
NamedExpressionPtr UnresolvedAttribute::new_instance() const {
    auto access = execution::CurrentAccess::get();
    return access.cast<const NamedExpression>(self());
}
AttributePtr UnresolvedAttribute::with_name(std::string name) const {
    auto access = execution::CurrentAccess::get();
    return access.cast<const Attribute>(NodeFactory<UnresolvedAttribute>::make(access, std::vector<std::string>{std::move(name)}));
}
bool UnresolvedAttribute::same_parameters(const Expression &other) const { return name_parts() == dynamic_cast<const UnresolvedAttribute &>(other).name_parts(); }
size_t UnresolvedAttribute::parameter_hash() const { return strings_hash(name_parts()); }
Expression::Ptr UnresolvedAttribute::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("UnresolvedAttribute arity");
    return access.cast<const Expression>(NodeFactory<UnresolvedAttribute>::make(access, name_parts()));
}
AnyTreeNode::JsonFields UnresolvedAttribute::json_fields() const { return {{"name", quote_json(name())}}; }
std::string UnresolvedAttribute::sql() const {
    std::string output;
    for (size_t i = 0; i < name_parts().size(); ++i) { if (i) output += '.'; output += quote_identifier(name_parts()[i]); }
    return output;
}
OuterReference::Prepared OuterReference::prepare(PlanningOwnerAccess &access, NamedExpressionPtr expression) {
    auto origin = capture_origin();
    if (!expression) throw std::invalid_argument("null OuterReference expression");
    return {{std::move(origin), Fields(std::make_tuple(access.member(expression), std::vector<cppgc::Member<const Expression>>{}))}};
}
OuterReference::OuterReference(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
    : NamedExpression(access, std::move(prepared.origin)), fields_(std::move(prepared.fields)) {
    static_assert(std::is_nothrow_move_constructible_v<Fields>);
}
NamedExpressionPtr OuterReference::expression() const {
    auto access = execution::CurrentAccess::get();
    return access.local(fields_.get<0>());
}
NamedExpressionPtr OuterReference::new_instance() const {
    auto access = execution::CurrentAccess::get();
    return access.cast<const NamedExpression>(NodeFactory<OuterReference>::make(access, expression()->new_instance()));
}
} // namespace cspark::catalyst
