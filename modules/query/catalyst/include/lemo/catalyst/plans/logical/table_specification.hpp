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
// Spark 4.0.1 v2Commands.scala TableSpecBase/TableSpec; statements.scala SerdeInfo/FormatClasses.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/table_spec.hpp"
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
#include <regex>
#include <locale>
#include <variant>
namespace lemo::catalyst {
namespace table_specification_detail {
inline std::string text(const std::string &value) { return AnyTreeNode::quote_json(value); }
inline std::string text(const std::optional<std::string> &value) { return value ? text(*value) : "null"; }
inline std::string properties_json(const TableSpecBase::Properties &properties) {
    std::string result = "{";
    for (const auto &entry : properties) { if (result.size() > 1) result += ','; result += text(entry.first) + ':' + text(entry.second); }
    return result + '}';
}
inline std::string serde_json(SerdeInfo::Ptr serde) {
    if (!serde) return "null";
    const auto formats = serde->format_classes();
    const auto format_json = formats ? "{\"input\":" + text(formats->input()) + ",\"output\":" + text(formats->output()) + '}' : "null";
    return "{\"storedAs\":" + text(serde->stored_as()) + ",\"formatClasses\":" + format_json + ",\"serde\":" + text(serde->serde()) +
        ",\"serdeProperties\":" + properties_json(serde->serde_properties()) + '}';
}
inline TableSpecBase::Properties redact_properties(TableSpecBase::Properties properties) {
    // Utils.redact(Map) reads the pattern from this map itself, not SQLConf.
    const std::string source_default = "(?i)secret|password|token|access[.]?key";
    const auto configured = properties.find("spark.redaction.regex");
    const auto pattern = configured == properties.end() ? source_default : configured->second;
    if (!pattern.empty() && pattern != source_default) throw UnsupportedMetadataOperation("custom Java redaction regex is not qualified for UnresolvedTableSpec diagnostics");
    static const std::regex source_pattern = [] {
        std::regex expression; expression.imbue(std::locale::classic());
        expression.assign("secret|password|token|access[.]?key", std::regex::ECMAScript | std::regex::icase);
        return expression;
    }();
    for (auto &entry : properties)
        if (pattern.empty() || std::regex_search(entry.first, source_pattern) || std::regex_search(entry.second, source_pattern)) entry.second = "*********(redacted)";
    return properties;
}
}
class OptionList final : public UnevaluableExpression<Expression> {
    using Shape = UnevaluableExpression<Expression>;
    using StoredValues = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<std::vector<std::string>, StoredValues> fields; };
    friend struct NodeFactory<OptionList>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::pair<std::string, Expression::Ptr>> options) {
        auto origin = capture_origin(); std::vector<std::string> keys; StoredValues values;
        for (auto &entry : options) {
            if (!entry.second) throw std::invalid_argument("OptionList requires expression values");
            keys.push_back(std::move(entry.first)); values.push_back(access.member(entry.second));
        }
        return {std::move(origin), {std::move(keys), std::move(values)}};
    }
public:
    using Ptr = PlanningBorrow<const OptionList>;
    using Options = std::vector<std::pair<std::string, Expression::Ptr>>;
    OptionList(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    Options options() const {
        auto access = CurrentAccess::get(); Options result;
        for (size_t i = 0; i < fields_.get<0>().size(); ++i) result.emplace_back(fields_.get<0>()[i], access.local(fields_.get<1>()[i]));
        return result;
    }
    PlanningChildrenView<const Expression> children() const override { return this->member_view(fields_.get<1>()); }
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::MAP(duckdb::LogicalType::VARCHAR, duckdb::LogicalType::VARCHAR); }
    TypeAnnotationsPtr type_annotations() const override { return TypeAnnotations::map(data_type(), true); }
    bool resolved() const override { for (const auto &value : children()) if (!value->resolved()) return false; return true; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "OptionList"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override {
        std::string text = "[";
        for (const auto &entry : options()) { if (text.size() > 1) text += ','; text += '[' + quote_json(entry.first) + ',' + entry.second->as_code() + ']'; }
        return text + ']';
    }
    JsonFields json_fields() const override {
        std::string text = "[";
        for (const auto &entry : options()) { if (text.size() > 1) text += ','; text += '[' + quote_json(entry.first) + ',' + entry.second->to_json() + ']'; }
        return {{"options", text + ']'}};
    }
protected:
    Expression::Ptr copy_with_children(Children children) const override {
        if (children.size() != fields_.get<0>().size()) throw std::invalid_argument("OptionList option/child arity");
        Options options;
        for (size_t i = 0; i < children.size(); ++i) options.emplace_back(fields_.get<0>()[i], children[i]);
        auto access = CurrentAccess::get(); return NodeFactory<OptionList>::make(access, std::move(options));
    }
    bool same_parameters(const Expression &expression) const override { return fields_.get<0>() == static_cast<const OptionList &>(expression).fields_.get<0>(); }
    size_t parameter_hash() const override { size_t hash = 1; for (const auto &key : fields_.get<0>()) hash = hash * 31 + std::hash<std::string>{}(key); return hash; }
private:
    PlanningFields<std::vector<std::string>, StoredValues> fields_;
};
class UnresolvedTableSpec final : public UnevaluableExpression<UnaryExpression>, public TableSpecBase {
    using Shape = UnevaluableExpression<UnaryExpression>;
    struct GCArgs {
        PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children;
        std::tuple<Properties, std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, cppgc::Member<const SerdeInfo>, bool> fields;
    };
    friend struct NodeFactory<UnresolvedTableSpec>;
    static GCArgs prepare(PlanningOwnerAccess &access, Properties properties, std::optional<std::string> provider, OptionList::Ptr option_expression,
            std::optional<std::string> location, std::optional<std::string> comment, std::optional<std::string> collation, SerdeInfo::Ptr serde, bool external) {
        auto origin = capture_origin(); auto children = UnaryLike<Expression>::prepare_children(access, {option_expression});
        return {std::move(origin), std::move(children), {std::move(properties), std::move(provider), std::move(location), std::move(comment), std::move(collation), access.member(serde), external}};
    }
public:
    using Ptr = PlanningBorrow<const UnresolvedTableSpec>;
    UnresolvedTableSpec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const Properties &properties() const override { return fields_.get<0>(); }
    const std::optional<std::string> &provider() const override { return fields_.get<1>(); }
    OptionList::Ptr option_expression() const { return CurrentAccess::get().cast<const OptionList>(child()); }
    const std::optional<std::string> &location() const override { return fields_.get<2>(); }
    const std::optional<std::string> &comment() const override { return fields_.get<3>(); }
    const std::optional<std::string> &collation() const override { return fields_.get<4>(); }
    SerdeInfo::Ptr serde() const override { return CurrentAccess::get().local(fields_.get<5>()); }
    bool external() const override { return fields_.get<6>(); }
    duckdb::LogicalType data_type() const override {
        throw AnalysisException("_LEGACY_ERROR_TEMP_3113", "", {}, CurrentOrigin::get(), "UnresolvedTableSpec doesn't have a data type");
    }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnresolvedTableSpec"; }
    std::string arg_string(int32_t) const override { return arguments(properties()); }
    std::string simple_string(int32_t = 25) const override { return node_name() + ' ' + arguments(table_specification_detail::redact_properties(properties())); }
    std::string code_arguments() const override { return arguments(properties()); }
    JsonFields json_fields() const override {
        using namespace table_specification_detail;
        return {{"properties", properties_json(properties())}, {"provider", text(provider())}, {"optionExpression", option_expression()->to_json()},
            {"location", text(location())}, {"comment", text(comment())}, {"collation", text(collation())}, {"serde", serde_json(serde())}, {"external", external() ? "true" : "false"}};
    }
protected:
    Expression::Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get(); const auto options = access.cast<const OptionList>(children.at(0));
        if (!options) throw std::invalid_argument("UnresolvedTableSpec requires OptionList child");
        return NodeFactory<UnresolvedTableSpec>::make(access, properties(), provider(), options, location(), comment(), collation(), serde(), external());
    }
    bool same_parameters(const Expression &expression) const override {
        const auto &other = static_cast<const UnresolvedTableSpec &>(expression); const auto a = serde(), b = other.serde();
        return properties() == other.properties() && provider() == other.provider() && location() == other.location() && comment() == other.comment() &&
            collation() == other.collation() && bool(a) == bool(b) && (!a || a->equals(*b)) && external() == other.external();
    }
    size_t parameter_hash() const override {
        size_t hash = table_spec_detail::hash_strings(properties());
        for (const auto &value : {provider(), location(), comment(), collation()}) hash = hash * 31 + table_spec_detail::hash_optional(value);
        const auto value = serde(); return (hash * 31 + (value ? value->hash_code() : 0)) * 31 + size_t(external());
    }
private:
    std::string arguments(const Properties &properties) const {
        using namespace table_specification_detail;
        return properties_json(properties) + ',' + text(provider()) + ',' + option_expression()->as_code() + ',' + text(location()) + ',' + text(comment()) + ',' +
            text(collation()) + ',' + serde_json(serde()) + ',' + (external() ? "true" : "false");
    }
    PlanningFields<Properties, std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, cppgc::Member<const SerdeInfo>, bool> fields_;
};
// The pinned TableSpecBase has exactly these two concrete implementations.
// Keep the GC alternatives explicit; no untraced interface pointer is retained.
using TableSpecification = std::variant<TableSpec::Ptr, UnresolvedTableSpec::Ptr>;
} // namespace lemo::catalyst
