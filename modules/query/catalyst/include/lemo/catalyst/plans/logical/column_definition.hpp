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
#pragma once
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/catalog/column.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/parser/parser_interface.hpp"
#include "lemo/catalyst/errors/data_type_errors_base.hpp"
#include <cmath>
#include <iomanip>
#include <limits>
#include <locale>
#include <sstream>
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/catalog/column_default_value.hpp"
namespace lemo::catalyst {

class DefaultValueExpression final : public UnevaluableExpression<UnaryExpression> {
    using Shape = UnevaluableExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; PlanningFields<std::string> fields; };
    friend struct NodeFactory<DefaultValueExpression>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::string original_sql) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children), PlanningFields<std::string>(std::make_tuple(std::move(original_sql)))};
    }
public:
    DefaultValueExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
    const std::string &original_sql() const { return fields_.get<0>(); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    ColumnDefaultValue::Ptr to_v2(const std::string &statement, const std::string &column_name) const {
        auto access = CurrentAccess::get();
        const auto literal = access.cast<const Literal>(child());
        if (!literal) {
            struct Formatter final : lemo::sql::errors::DataTypeErrorsBase {};
            const Formatter formatter;
            throw AnalysisException("INVALID_DEFAULT_VALUE.NOT_CONSTANT", "42623",
                {{"statement", formatter.to_sql_stmt(statement)}, {"colName", formatter.to_sql_id(column_name)}, {"defaultValue", original_sql()}},
                CurrentOrigin::get(), "DEFAULT value must be a literal at column metadata conversion");
        }
        const auto value = NodeFactory<connector::LiteralValue>::make(access, literal->value(), AnnotatedType(literal->data_type(), literal->type_annotations()));
        return NodeFactory<ColumnDefaultValue>::make(access, original_sql(), value);
    }
    std::string node_name() const override { return "DefaultValueExpression"; }
    std::string arg_string(int32_t) const override { return fields_.get<0>(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + quote_json(fields_.get<0>()); }
    JsonFields json_fields() const override { return {{"originalSQL", quote_json(fields_.get<0>())}, {"child", child()->to_json()}}; }
protected:
    Ptr copy_with_children(Children c) const override { if (c.size() != 1) throw std::invalid_argument("DefaultValueExpression arity"); auto access = execution::CurrentAccess::get(); return NodeFactory<DefaultValueExpression>::make(access, c[0], fields_.get<0>()); }
    bool same_parameters(const Expression &e) const override { return fields_.get<0>() == static_cast<const DefaultValueExpression &>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(fields_.get<0>()); }
private:
    const PlanningFields<std::string> fields_;
};
namespace column_definition_detail {
inline std::string metadata_json(const Metadata &metadata);
inline std::string metadata_value_json(const MetadataValue &value) {
    return std::visit([](const auto &item) -> std::string {
        using T = std::decay_t<decltype(item)>;
        if constexpr (std::is_same_v<T, std::monostate>) return "null";
        else if constexpr (std::is_same_v<T, bool>) return item ? "true" : "false";
        else if constexpr (std::is_same_v<T, int64_t>) return std::to_string(item);
        else if constexpr (std::is_same_v<T, double>) {
            if (!std::isfinite(item)) throw UnsupportedMetadataOperation("non-finite ColumnDefinition metadata JSON formatter");
            std::ostringstream out; out.imbue(std::locale::classic()); out << std::setprecision(std::numeric_limits<double>::max_digits10) << item;
            auto text = out.str();
            if (text.find_first_of(".eE") == std::string::npos) text += ".0";
            return text;
        } else if constexpr (std::is_same_v<T, std::string>) return AnyTreeNode::quote_json(item);
        else if constexpr (std::is_same_v<T, Metadata>) return metadata_json(item);
        else {
            std::string text = "[";
            for (size_t i = 0; i < item.size(); ++i) {
                if (i) text += ',';
                const typename T::value_type element = item[i];
                text += metadata_value_json(MetadataValue{MetadataValue::Value(element)});
            }
            return text + ']';
        }
    }, value.value);
}
inline std::string metadata_json(const Metadata &metadata) {
    std::string text = "{";
    for (const auto &entry : metadata.entries()) {
        if (text.size() > 1) text += ',';
        text += AnyTreeNode::quote_json(entry.first) + ':' + metadata_value_json(entry.second);
    }
    return text + '}';
}
inline std::string optional_text(const std::optional<std::string> &text) { return text ? AnyTreeNode::quote_json(*text) : "null"; }
inline std::string identity_json(const std::shared_ptr<const IdentityColumnSpec> &spec) {
    if (!spec) return "null";
    return "{\"start\":" + std::to_string(spec->get_start()) + ",\"step\":" + std::to_string(spec->get_step()) + ",\"allowExplicitInsert\":" +
        (spec->is_allow_explicit_insert() ? "true" : "false") + '}';
}
}
// ColumnDefinition.scala:37-93. This expression owns declaration metadata;
// its only child is the optional DefaultValueExpression, never an evaluator.
class ColumnDefinition final : public UnevaluableExpression<Expression> {
    using Shape = UnevaluableExpression<Expression>;
    using StoredDefault = std::vector<cppgc::Member<const Expression>>;
    using Identity = QualifiedNative<std::shared_ptr<const IdentityColumnSpec>>;
    struct GCArgs {
        PreparedOrigin origin;
        std::tuple<std::string, QualifiedNative<AnnotatedType>, bool, std::optional<std::string>, StoredDefault, std::optional<std::string>, Identity, QualifiedNative<Metadata>> fields;
    };
    friend struct NodeFactory<ColumnDefinition>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string name, AnnotatedType type, bool nullable = true,
            std::optional<std::string> comment = {}, PlanningBorrow<const DefaultValueExpression> default_value = {},
            std::optional<std::string> generation_expression = {}, std::shared_ptr<const IdentityColumnSpec> identity = {}, Metadata metadata = {}) {
        auto origin = capture_origin();
        if (generation_expression && identity) throw std::logic_error("A ColumnDefinition cannot contain both a generation expression and an identity column spec.");
        StoredDefault children;
        if (default_value) children.push_back(access.member(default_value));
        return {std::move(origin), {std::move(name), qualify_native(std::move(type)), nullable, std::move(comment), std::move(children),
            std::move(generation_expression), qualify_native(std::move(identity)), qualify_native(std::move(metadata))}};
    }
public:
    using Ptr = PlanningBorrow<const ColumnDefinition>;
    ColumnDefinition(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    const std::string &name() const { return fields_.get<0>(); }
    const AnnotatedType &annotated_type() const { return fields_.get<1>().get(); }
    duckdb::LogicalType data_type() const override { return annotated_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return annotated_type().annotations; }
    bool nullable() const override { return fields_.get<2>(); }
    const std::optional<std::string> &comment() const { return fields_.get<3>(); }
    PlanningBorrow<const DefaultValueExpression> default_value() const {
        if (fields_.get<4>().empty()) return {};
        auto access = CurrentAccess::get(); return access.cast<const DefaultValueExpression>(access.local(fields_.get<4>()[0]));
    }
    const std::optional<std::string> &generation_expression() const { return fields_.get<5>(); }
    const std::shared_ptr<const IdentityColumnSpec> &identity_column_spec() const { return fields_.get<6>().get(); }
    const Metadata &metadata() const { return fields_.get<7>().get(); }
    PlanningChildrenView<const Expression> children() const override { return this->member_view(fields_.get<4>()); }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
    StructField to_v1_column() const {
        MetadataBuilder metadata;
        metadata.with_metadata(this->metadata());
        if (comment()) metadata.put("comment", *comment());
        if (const auto value = default_value()) {
            metadata.put("CURRENT_DEFAULT", value->original_sql());
            const auto literal = CurrentAccess::get().cast<const Literal>(value->child());
            metadata.put("EXISTS_DEFAULT", literal ? literal->sql() : value->original_sql());
        }
        if (generation_expression()) metadata.put("GENERATION_EXPRESSION", *generation_expression());
        if (const auto &identity = identity_column_spec()) {
            metadata.put("identity.start", identity->get_start());
            metadata.put("identity.step", identity->get_step());
            metadata.put("identity.allowExplicitInsert", identity->is_allow_explicit_insert());
        }
        return {name(), data_type(), nullable(), metadata.build(), type_annotations()};
    }
    Column::Ptr to_v2_column(const std::string &statement) const {
        auto access = CurrentAccess::get();
        const auto value = default_value();
        const auto converted_default = value ? value->to_v2(statement, name()) : ColumnDefaultValue::Ptr{};
        const auto metadata_text = metadata().empty() ? std::optional<std::string>{} : std::optional<std::string>{column_definition_detail::metadata_json(metadata())};
        return NodeFactory<ColumnImpl>::make(access, name(), annotated_type(), nullable(), comment(), converted_default, generation_expression(), identity_column_spec(), metadata_text);
    }
    static Ptr from_v1_column(const StructField &column, ParserInterface &parser) {
        const auto &metadata = column.metadata;
        const auto remaining = metadata.without({"comment", "CURRENT_DEFAULT", "EXISTS_DEFAULT", "GENERATION_EXPRESSION", "identity.start", "identity.step", "identity.allowExplicitInsert"});
        auto access = CurrentAccess::get(); PlanningBorrow<const DefaultValueExpression> value;
        // StructField wraps these strings in Option: a present null is None.
        const auto text = [&](const std::string &key) -> std::optional<std::string> {
            if (!metadata.contains(key) || std::holds_alternative<std::monostate>(metadata.entries().at(key).value)) return std::nullopt;
            return metadata.get<std::string>(key);
        };
        const auto current_default = text("CURRENT_DEFAULT");
        if (current_default && text("EXISTS_DEFAULT")) {
            value = NodeFactory<DefaultValueExpression>::make(access, parser.parse_expression(*current_default), *current_default);
        }
        std::shared_ptr<const IdentityColumnSpec> identity;
        if (metadata.contains("identity.start")) identity = std::make_shared<const IdentityColumnSpec>(metadata.get<int64_t>("identity.start"), metadata.get<int64_t>("identity.step"), metadata.get<bool>("identity.allowExplicitInsert"));
        // GeneratedColumn uses Some, not Option. Preserve that distinction:
        // Some(null) has no representation in the native optional string contract.
        if (metadata.contains("GENERATION_EXPRESSION") && !text("GENERATION_EXPRESSION"))
            throw UnsupportedMetadataOperation("null generation expression (Spark Some(null))");
        return NodeFactory<ColumnDefinition>::make(access, column.name, AnnotatedType(column.data_type, column.type_annotations), column.nullable,
            text("comment"), value, text("GENERATION_EXPRESSION"), std::move(identity), remaining);
    }
    std::string node_name() const override { return "ColumnDefinition"; }
    std::string arg_string(int32_t) const override { return name(); }
    std::string code_arguments() const override {
        const auto value = default_value();
        return quote_json(name()) + ',' + quote_json(data_type().ToString()) + ',' + (nullable() ? "true" : "false") + ',' + column_definition_detail::optional_text(comment()) + ',' +
            (value ? value->as_code() : "null") + ',' + column_definition_detail::optional_text(generation_expression()) + ',' + column_definition_detail::identity_json(identity_column_spec()) + ',' +
            column_definition_detail::metadata_json(metadata());
    }
    JsonFields json_fields() const override {
        const auto value = default_value();
        return {{"name", quote_json(name())}, {"dataType", quote_json(data_type().ToString())}, {"nullable", nullable() ? "true" : "false"},
            {"comment", column_definition_detail::optional_text(comment())}, {"defaultValue", value ? value->to_json() : "null"},
            {"generationExpression", column_definition_detail::optional_text(generation_expression())}, {"identityColumnSpec", column_definition_detail::identity_json(identity_column_spec())}, {"metadata", "{}"}};
    }
protected:
    Expression::Ptr copy_with_children(Children children) const override {
        if (children.size() > 1) throw std::invalid_argument("ColumnDefinition has at most one default child");
        auto access = CurrentAccess::get(); PlanningBorrow<const DefaultValueExpression> value;
        if (!children.empty()) {
            value = access.cast<const DefaultValueExpression>(children[0]);
            if (!value) throw std::invalid_argument("ColumnDefinition requires DefaultValueExpression child");
        }
        return NodeFactory<ColumnDefinition>::make(access, name(), annotated_type(), nullable(), comment(), value, generation_expression(), identity_column_spec(), metadata());
    }
    bool same_parameters(const Expression &expression) const override {
        const auto &other = static_cast<const ColumnDefinition &>(expression);
        const auto &identity = identity_column_spec(), &theirs = other.identity_column_spec();
        return name() == other.name() && annotated_type() == other.annotated_type() && nullable() == other.nullable() && comment() == other.comment() &&
            generation_expression() == other.generation_expression() && bool(identity) == bool(theirs) && (!identity || identity->equals(*theirs)) && metadata() == other.metadata();
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(name());
        const auto mix = [&](size_t value) { hash = hash * 31 + value; };
        mix(data_type().Hash()); mix(type_annotations_hash(type_annotations())); mix(size_t(nullable()));
        mix(comment() ? std::hash<std::string>{}(*comment()) : 0);
        mix(generation_expression() ? std::hash<std::string>{}(*generation_expression()) : 0);
        mix(identity_column_spec() ? identity_column_spec()->hash_code() : 0); mix(metadata().hash_code());
        return hash;
    }
private:
    PlanningFields<std::string, QualifiedNative<AnnotatedType>, bool, std::optional<std::string>, StoredDefault, std::optional<std::string>, Identity, QualifiedNative<Metadata>> fields_;
};

} // namespace lemo::catalyst
