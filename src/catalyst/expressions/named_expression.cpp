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
AttributePtr Attribute::to_attribute() const { return std::dynamic_pointer_cast<const Attribute>(self()); }
AttributeSet Attribute::references() const { return AttributeSet(to_attribute()); }
AttributeReference::Prepared AttributeReference::prepare(std::string &&name, duckdb::LogicalType &&type,
        bool nullable, Metadata &&metadata, ExprId id, std::vector<std::string> &&qualifier,
        std::optional<TypeAnnotationsPtr> &&annotations) {
    auto origin = capture_origin();
    auto prepared_name = std::move(name);
    auto prepared_type = std::move(type);
    // An engaged optional containing nullptr is intentionally different from
    // absence: only absence asks the native schema to create empty annotations.
    auto prepared_annotations = annotations ? *annotations : TypeAnnotations::native_empty(prepared_type);
    Prepared prepared{std::move(origin), std::move(prepared_name), std::move(prepared_type),
        std::move(prepared_annotations), nullable, std::move(metadata), id, std::move(qualifier)};
    validate_type_annotations(prepared.type, prepared.annotations);
    return prepared;
}
AttributeReference::AttributeReference(std::string name, duckdb::LogicalType type, bool nullable, Metadata metadata,
        ExprId id, std::vector<std::string> qualifier, std::optional<TypeAnnotationsPtr> annotations)
    : AttributeReference(prepare(std::move(name), std::move(type), nullable, std::move(metadata), id,
        std::move(qualifier), std::move(annotations))) {}
AttributeReference::AttributeReference(Prepared &&prepared) noexcept
    : Attribute(std::move(prepared.origin)), name_(std::move(prepared.name)), type_(std::move(prepared.type)),
      annotations_(std::move(prepared.annotations)), nullable_(prepared.nullable), metadata_(std::move(prepared.metadata)),
      id_(prepared.id), qualifier_(std::move(prepared.qualifier)) {
    static_assert(std::is_nothrow_move_constructible_v<Prepared>);
    static_assert(std::is_nothrow_move_constructible_v<std::string>);
    static_assert(std::is_nothrow_move_constructible_v<duckdb::LogicalType>);
    static_assert(std::is_nothrow_move_constructible_v<TypeAnnotationsPtr>);
    static_assert(std::is_nothrow_move_constructible_v<Metadata>);
    static_assert(std::is_nothrow_copy_constructible_v<ExprId>);
    static_assert(std::is_nothrow_move_constructible_v<std::vector<std::string>>);
}
bool AttributeReference::same_parameters(const Expression &expression) const {
    const auto &other = dynamic_cast<const AttributeReference &>(expression);
    return name_ == other.name_ && type_.EqualsIncludingCollation(other.type_) && same_type_annotations(annotations_, other.annotations_) && nullable_ == other.nullable_ &&
        metadata_ == other.metadata_ && id_ == other.id_ && qualifier_ == other.qualifier_;
}
size_t AttributeReference::parameter_hash() const {
    auto hash = combine(std::hash<std::string>{}(name_), type_.Hash());
    hash = combine(hash, type_annotations_hash(annotations_)); hash = combine(hash, nullable_); hash = combine(hash, metadata_.hash_code());
    return combine(combine(hash, id_.hash_code()), strings_hash(qualifier_));
}
Expression::Ptr AttributeReference::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("AttributeReference arity");
    return std::make_shared<AttributeReference>(name_, type_, nullable_, metadata_, id_, qualifier_, annotations_);
}
Expression::Ptr AttributeReference::compute_canonicalized() const {
    return std::make_shared<AttributeReference>("none", type_, true, Metadata{}, id_, std::vector<std::string>{}, annotations_);
}
std::shared_ptr<const NamedExpression> AttributeReference::new_instance() const {
    return std::make_shared<AttributeReference>(name_, type_, nullable_, metadata_, ExprId::new_expr_id(), qualifier_, annotations_);
}
AttributePtr AttributeReference::with_nullability(bool nullable) const {
    return nullable == nullable_ ? to_attribute() : std::make_shared<AttributeReference>(name_, type_, nullable, metadata_, id_, qualifier_, annotations_);
}
AttributePtr AttributeReference::with_name(std::string name) const {
    return name == name_ ? to_attribute() : std::make_shared<AttributeReference>(std::move(name), type_, nullable_, metadata_, id_, qualifier_, annotations_);
}
AttributePtr AttributeReference::with_qualifier(std::vector<std::string> qualifier) const {
    return qualifier == qualifier_ ? to_attribute() : std::make_shared<AttributeReference>(name_, type_, nullable_, metadata_, id_, std::move(qualifier), annotations_);
}
AttributePtr AttributeReference::with_metadata(Metadata metadata) const {
    return std::make_shared<AttributeReference>(name_, type_, nullable_, std::move(metadata), id_, qualifier_, annotations_);
}
AttributePtr AttributeReference::with_expr_id(ExprId id) const {
    return id == id_ ? to_attribute() : std::make_shared<AttributeReference>(name_, type_, nullable_, metadata_, id, qualifier_, annotations_);
}
AttributePtr AttributeReference::with_data_type(duckdb::LogicalType type) const {
    auto annotations = type_.EqualsIncludingCollation(type) ? annotations_ : TypeAnnotationsPtr{};
    return std::make_shared<AttributeReference>(name_, std::move(type), nullable_, metadata_, id_, qualifier_, std::move(annotations));
}
AttributePtr AttributeReference::with_type_annotations(TypeAnnotationsPtr annotations) const {
    return std::make_shared<AttributeReference>(name_, type_, nullable_, metadata_, id_, qualifier_, std::move(annotations));
}
std::string AttributeReference::arg_string(size_t) const { return name_ + '#' + std::to_string(id_.id) + ": " + type_.ToString(); }
std::string AttributeReference::code_arguments() const { return quote_json(name_) + "," + quote_json(type_.ToString()); }
AnyTreeNode::JsonFields AttributeReference::json_fields() const {
    return {{"name", quote_json(name_)}, {"dataType", quote_json(type_.ToString())}, {"nullable", nullable_ ? "true" : "false"}, {"exprId", std::to_string(id_.id)}};
}
Alias::Prepared Alias::prepare(Ptr &&child, std::string &&name, ExprId id, std::vector<std::string> &&qualifier,
        std::optional<Metadata> &&explicit_metadata, std::vector<std::string> &&non_inheritable_metadata_keys) {
    // Alias owns this vector directly, rather than inheriting UnaryLike. Its
    // original NamedExpression parent captures Origin before vector allocation.
    auto origin = capture_origin();
    Prepared prepared{std::move(origin), Children{std::move(child)}, std::move(name), id, std::move(qualifier),
        std::move(explicit_metadata), std::move(non_inheritable_metadata_keys)};
    if (!prepared.children[0]) throw std::invalid_argument("null Alias child");
    return prepared;
}
Alias::Alias(Ptr child, std::string name, ExprId id, std::vector<std::string> qualifier,
        std::optional<Metadata> explicit_metadata, std::vector<std::string> non_inheritable_metadata_keys)
    : Alias(prepare(std::move(child), std::move(name), id, std::move(qualifier), std::move(explicit_metadata),
        std::move(non_inheritable_metadata_keys))) {}
Alias::Alias(Prepared &&prepared) noexcept
    : NamedExpression(std::move(prepared.origin)), children_(std::move(prepared.children)),
      name_(std::move(prepared.name)), id_(prepared.id), qualifier_(std::move(prepared.qualifier)),
      explicit_metadata_(std::move(prepared.explicit_metadata)),
      non_inheritable_metadata_keys_(std::move(prepared.non_inheritable_metadata_keys)) {
    static_assert(std::is_nothrow_move_constructible_v<Prepared>);
    static_assert(std::is_nothrow_move_constructible_v<Children>);
    static_assert(std::is_nothrow_move_constructible_v<std::string>);
    static_assert(std::is_nothrow_copy_constructible_v<ExprId>);
    static_assert(std::is_nothrow_move_constructible_v<std::vector<std::string>>);
    static_assert(std::is_nothrow_move_constructible_v<std::optional<Metadata>>);
}
bool Alias::resolved() const { return Expression::resolved() && !dynamic_cast<const Generator *>(child().get()); }
Metadata Alias::metadata() const {
    if (explicit_metadata_) return *explicit_metadata_;
    if (const auto *named = dynamic_cast<const NamedExpression *>(child().get())) return named->metadata().without(non_inheritable_metadata_keys_);
    if (const auto *field = dynamic_cast<const GetStructField *>(child().get())) return field->metadata().without(non_inheritable_metadata_keys_);
    return {};
}
AttributePtr Alias::to_attribute() const {
    if (!resolved()) return UnresolvedAttribute::quoted(name_);
    return std::make_shared<AttributeReference>(name_, child()->data_type(), child()->nullable(), metadata(), id_, qualifier_, child()->type_annotations());
}
std::shared_ptr<const NamedExpression> Alias::new_instance() const {
    return std::make_shared<Alias>(child(), name_, ExprId::new_expr_id(), qualifier_, explicit_metadata_, non_inheritable_metadata_keys_);
}
std::shared_ptr<const NamedExpression> Alias::with_name(std::string name) const {
    return std::make_shared<Alias>(child(), std::move(name), id_, qualifier_, explicit_metadata_, non_inheritable_metadata_keys_);
}
bool Alias::same_parameters(const Expression &expression) const {
    const auto &other = dynamic_cast<const Alias &>(expression);
    return name_ == other.name_ && id_ == other.id_ && qualifier_ == other.qualifier_ &&
        explicit_metadata_ == other.explicit_metadata_ && non_inheritable_metadata_keys_ == other.non_inheritable_metadata_keys_;
}
size_t Alias::parameter_hash() const {
    auto hash = combine(std::hash<std::string>{}(name_), id_.hash_code());
    hash = combine(hash, strings_hash(qualifier_));
    return combine(hash, explicit_metadata_ ? explicit_metadata_->hash_code() : 0);
}
Expression::Ptr Alias::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("Alias arity");
    return std::make_shared<Alias>(children[0], name_, id_, qualifier_, explicit_metadata_, non_inheritable_metadata_keys_);
}
std::string Alias::arg_string(size_t) const { return name_ + '#' + std::to_string(id_.id); }
std::string Alias::code_arguments() const { return child()->as_code() + ',' + quote_json(name_); }
AnyTreeNode::JsonFields Alias::json_fields() const { return {{"child", "0"}, {"name", quote_json(name_)}, {"exprId", std::to_string(id_.id)}}; }
std::string Alias::sql() const { return child()->sql() + " AS " + qualified_name(); }

UnresolvedAttribute::UnresolvedAttribute(std::vector<std::string> name_parts)
    : name_parts_(std::move(name_parts)), name_(unresolved_name(name_parts_)) {}
ExprId UnresolvedAttribute::expr_id() const { throw std::logic_error("unresolved attribute: exprId"); }
duckdb::LogicalType UnresolvedAttribute::data_type() const { throw std::logic_error("unresolved attribute: dataType"); }
bool UnresolvedAttribute::nullable() const { throw std::logic_error("unresolved attribute: nullable"); }
const std::vector<std::string> &UnresolvedAttribute::qualifier() const { throw std::logic_error("unresolved attribute: qualifier"); }
std::shared_ptr<const NamedExpression> UnresolvedAttribute::new_instance() const { return std::dynamic_pointer_cast<const NamedExpression>(self()); }
AttributePtr UnresolvedAttribute::with_name(std::string name) const { return std::make_shared<UnresolvedAttribute>(std::vector<std::string>{std::move(name)}); }
bool UnresolvedAttribute::same_parameters(const Expression &other) const { return name_parts_ == dynamic_cast<const UnresolvedAttribute &>(other).name_parts_; }
size_t UnresolvedAttribute::parameter_hash() const { return strings_hash(name_parts_); }
Expression::Ptr UnresolvedAttribute::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("UnresolvedAttribute arity");
    return std::make_shared<UnresolvedAttribute>(name_parts_);
}
AnyTreeNode::JsonFields UnresolvedAttribute::json_fields() const { return {{"name", quote_json(name_)}}; }
std::string UnresolvedAttribute::sql() const {
    std::string output;
    for (size_t i = 0; i < name_parts_.size(); ++i) { if (i) output += '.'; output += quote_identifier(name_parts_[i]); }
    return output;
}
} // namespace cspark::catalyst
