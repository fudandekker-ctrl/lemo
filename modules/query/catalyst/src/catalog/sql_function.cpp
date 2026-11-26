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
#include "lemo/catalyst/catalog/sql_function.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/catalog/catalog_function.hpp"
#include "lemo/catalyst/catalog/function_properties.hpp"
#include "lemo/catalyst/catalog/routine_type_renderer.hpp"
#include "lemo/catalyst/parser/parser_interface.hpp"
#include "lemo/catalyst/expressions/expression_info.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <algorithm>
#include <chrono>
namespace lemo::catalyst {
SQLFunction::SQLFunction(FunctionIdentifier name,std::optional<PlanSchema> input_param,ReturnType return_type,
    std::optional<std::string> expr_text,std::optional<std::string> query_text,std::optional<std::string> comment,
    std::optional<bool> deterministic,std::optional<bool> contains_sql,bool is_table_func,
    std::map<std::string,std::string> properties,std::optional<std::string> owner,int64_t create_time_ms)
    : name_(std::move(name)),input_param_(std::move(input_param)),return_type_(std::move(return_type)),
      expr_text_(std::move(expr_text)),query_text_(std::move(query_text)),comment_(std::move(comment)),
      deterministic_(deterministic),contains_sql_(contains_sql),is_table_func_(is_table_func),
      properties_(std::move(properties)),owner_(std::move(owner)),create_time_ms_(create_time_ms) {
    if (!expr_text_ && !query_text_) throw std::invalid_argument("SQLFunction requires expression or query text");
    if (is_table_func_ != std::holds_alternative<PlanSchema>(return_type_)) throw std::invalid_argument("SQLFunction return type kind does not match table/scalar flag");
}
const AnnotatedType &SQLFunction::get_scalar_func_return_type() const {
    if (const auto type=std::get_if<AnnotatedType>(&return_type_)) return *type;
    throw CatalystInternalError("This function is a table function, not a scalar function.",CurrentOrigin::get());
}
const PlanSchema &SQLFunction::get_table_func_return_cols() const {
    if (const auto type=std::get_if<PlanSchema>(&return_type_)) return *type;
    throw CatalystInternalError("This function is a scalar function, not a table function.",CurrentOrigin::get());
}
namespace {
constexpr const char *prefix = "sqlFunction.";
bool equals_ignore_case(std::string text, const std::string &expected) {
    for (char &c : text) if (c >= 'A' && c <= 'Z') c = char(c - 'A' + 'a');
    return text == expected;
}
bool parse_boolean(const std::string &text) {
    if (equals_ignore_case(text, "true")) return true;
    if (equals_ignore_case(text, "false")) return false;
    throw std::invalid_argument("invalid SQL routine boolean property");
}
std::optional<std::string> property(const FunctionProperties &props, const std::string &name) {
    const auto found = props.find(std::string(prefix) + name);
    return found == props.end() ? std::nullopt : std::optional<std::string>(found->second);
}
std::optional<bool> boolean_property(const FunctionProperties &props, const std::string &name) {
    const auto value = property(props, name);
    return value ? std::optional<bool>(parse_boolean(*value)) : std::nullopt;
}
void overlay(FunctionProperties &target, const FunctionProperties &source) {
    for (const auto &[key, value] : source) target[key] = value;
}
Expression::Ptr single_row_expression(LogicalPlan::Ptr plan) {
    auto access = CurrentAccess::get();
    const auto project = access.cast<const Project>(plan);
    if (project && project->project_list().size() == 1 && access.cast<const OneRowRelation>(project->child()))
        return project->project_list()[0];
    return {};
}
}
std::pair<std::optional<Expression::Ptr>,std::optional<execution::PlanningBorrow<const LogicalPlan>>>
SQLFunction::get_expression_and_query(ParserInterface &parser, bool table) const {
    std::optional<Expression::Ptr> expression;
    std::optional<LogicalPlan::Ptr> query;
    if (expr_text()) {
        expression = parser.parse_expression(*expr_text());
        if (!*expression) throw std::logic_error("routine parser returned null expression");
    }
    if (query_text()) {
        query = parser.parse_plan(*query_text());
        if (!*query) throw std::logic_error("routine parser returned null plan");
    }
    if (!table && !expression && query) {
        if (const auto direct = single_row_expression(*query)) return {direct, std::nullopt};
    }
    if (!table && expression && !query) {
        if (const auto subquery = CurrentAccess::get().cast<const ScalarSubquery>(*expression))
            if (const auto direct = single_row_expression(subquery->plan())) return {direct, std::nullopt};
    }
    return {expression, query};
}
FunctionProperties SQLFunction::sql_function_to_props(const RoutineTypeRenderer &renderer) const {
    FunctionProperties props;
    if (input_param()) {
        std::string fields;
        for (const auto &field : input_param()->fields) {
            if (!fields.empty()) fields += ", ";
            fields += renderer.field_ddl(field);
        }
        props["sqlFunction.inputParam"] = std::move(fields);
    }
    props["sqlFunction.returnType"] = std::visit([&](const auto &type) {
        using T = std::decay_t<decltype(type)>;
        if constexpr (std::is_same_v<T, AnnotatedType>) return renderer.data_type_sql(type);
        else return renderer.table_schema_ddl(type);
    }, return_type());
    const auto put = [&](const char *key, const std::optional<std::string> &value) { if (value) props[std::string(prefix) + key] = *value; };
    put("expression", expr_text()); put("query", query_text()); put("comment", comment());
    if (deterministic()) props["sqlFunction.deterministic"] = *deterministic() ? "true" : "false";
    if (contains_sql()) props["sqlFunction.containsSQL"] = *contains_sql() ? "true" : "false";
    props["sqlFunction.isTableFunc"] = is_table_func() ? "true" : "false";
    return props;
}
FunctionProperties SQLFunction::function_metadata_to_props() const {
    FunctionProperties props;
    if (owner()) props["sqlFunction.owner"] = *owner();
    props["sqlFunction.createTime"] = std::to_string(create_time_ms());
    return props;
}
std::shared_ptr<const CatalogFunction> SQLFunction::to_catalog_function(const RoutineTypeRenderer &renderer) const {
    auto props = sql_function_to_props(renderer);
    overlay(props, properties());
    return std::make_shared<const CatalogFunction>(name(), prefix, properties_to_function_resources(props, name()));
}
std::shared_ptr<const CatalogFunction> SQLFunction::to_catalog_function() const {
    throw std::logic_error("SQLFunction.toCatalogFunction requires the native routine type/DDL renderer");
}
execution::PlanningBorrow<const ExpressionInfo> SQLFunction::to_expression_info() const {
    throw std::logic_error("SQLFunction.toExpressionInfo requires the native routine type/DDL renderer");
}
execution::PlanningBorrow<const ExpressionInfo> SQLFunction::to_expression_info(const RoutineTypeRenderer &renderer) const {
    auto props = sql_function_to_props(renderer);
    overlay(props, function_metadata_to_props());
    overlay(props, properties());
    auto access = CurrentAccess::get();
    return NodeFactory<ExpressionInfo>::make(access, std::optional<std::string>(prefix), name().database, name().func_name,
        std::optional<std::string>(function_properties_json(props)), "", "", "", "", "", "", "sql_udf");
}
SQLFunction SQLFunction::from_catalog_function(const CatalogFunction &function, ParserInterface &parser) {
    try {
        std::vector<std::pair<int, std::u16string>> parts;
        for (const auto &resource : function.resources) {
            if (resource.resource_type != FunctionResourceType::FILE) continue;
            if (resource.uri.size() < 3) throw std::invalid_argument("truncated routine resource index");
            const auto index_text = function_resource_utf8(resource.uri.substr(0, 3));
            size_t consumed = 0;
            const auto index = std::stoi(index_text, &consumed);
            if (consumed != index_text.size()) throw std::invalid_argument("invalid routine resource index");
            parts.emplace_back(index, resource.uri.substr(3));
        }
        std::stable_sort(parts.begin(), parts.end(), [](const auto &left, const auto &right) { return left.first < right.first; });
        std::u16string blob;
        for (const auto &part : parts) blob += part.second;
        const auto props = function_properties_from_json(function_resource_utf8(blob));
        const bool table = parse_boolean(props.at("sqlFunction.isTableFunc"));
        auto return_type = parse_return_type_text(props.at("sqlFunction.returnType"), table, parser);
        if (!return_type) throw std::invalid_argument("catalog routine has no explicit return type");
        const auto input = property(props, "inputParam");
        auto parameters = input ? std::optional<PlanSchema>(parse_routine_param(*input, parser)) : std::nullopt;
        FunctionProperties other;
        for (const auto &[key, value] : props) if (key.compare(0, 12, prefix) != 0) other[key] = value;
        const auto now = std::chrono::duration_cast<std::chrono::milliseconds>(
            std::chrono::system_clock::now().time_since_epoch()).count();
        // Source fromCatalogFunction intentionally uses constructor defaults for
        // owner/createTime; reserved properties are not restored into these fields.
        return SQLFunction(function.identifier, std::move(parameters), std::move(*return_type), property(props, "expression"),
            property(props, "query"), property(props, "comment"), boolean_property(props, "deterministic"),
            boolean_property(props, "containsSQL"), table, std::move(other), std::nullopt, now);
    } catch (const std::exception &) {
        throw AnalysisException("CORRUPTED_CATALOG_FUNCTION", "",
            {{"identifier", function.identifier.to_string()}, {"className", function.class_name}}, CurrentOrigin::get(),
            "corrupted catalog function", std::current_exception());
    }
}
Expression::Ptr SQLFunction::parse_default(const std::string &text, ParserInterface &parser) { return parser.parse_expression(text); }
std::optional<SQLFunction::ReturnType> SQLFunction::parse_return_type_text(const std::string &text, bool table, ParserInterface &parser) {
    if (!table) {
        if (text.empty()) return std::nullopt;
        return ReturnType(parse_data_type(text, parser));
    }
    if (equals_ignore_case(text, "table")) return std::nullopt;
    return ReturnType(parse_table_schema(text, parser));
}
bool SQLFunction::is_sql_function(const std::string &class_name) { return class_name == prefix; }
FunctionProperties SQLFunction::catalog_and_namespace_to_props(const std::string &catalog, const std::vector<std::string> &names) {
    FunctionProperties props{{"catalogAndNamespace.numParts", std::to_string(names.size() + 1)}, {"catalogAndNamespace.part.0", catalog}};
    for (size_t i = 0; i < names.size(); ++i) props["catalogAndNamespace.part." + std::to_string(i + 1)] = names[i];
    return props;
}
FunctionProperties SQLFunction::referred_temp_names_to_props(const std::vector<std::vector<std::string>> &views,
        const std::vector<std::string> &functions, const std::vector<std::vector<std::string>> &variables) {
    return {{"referredTempViewNames", function_multipart_names_json(views)},
        {"referredTempFunctionsNames", function_names_json(functions)},
        {"referredTempVariableNames", function_multipart_names_json(variables)}};
}
bool SQLFunction::operator==(const SQLFunction &o) const {
    if (!(name_==o.name_) || input_param_.has_value()!=o.input_param_.has_value() || return_type_.index()!=o.return_type_.index()) return false;
    if (input_param_ && input_param_->fields!=o.input_param_->fields) return false;
    if (const auto type=std::get_if<AnnotatedType>(&return_type_)) { if (!(*type==std::get<AnnotatedType>(o.return_type_))) return false; }
    else if (std::get<PlanSchema>(return_type_).fields!=std::get<PlanSchema>(o.return_type_).fields) return false;
    return expr_text_==o.expr_text_ && query_text_==o.query_text_ && comment_==o.comment_ && deterministic_==o.deterministic_ &&
        contains_sql_==o.contains_sql_ && is_table_func_==o.is_table_func_ && properties_==o.properties_ && owner_==o.owner_ && create_time_ms_==o.create_time_ms_;
}
size_t SQLFunction::hash_code() const {
    size_t h=0;
    auto mix=[&](size_t value){h^=value+size_t{0x9e3779b9}+(h<<6)+(h>>2);};
    auto string=[&](const std::string &s){mix(std::hash<std::string>{}(s));};
    auto optional_string=[&](const std::optional<std::string> &s){mix(s.has_value());if(s)string(*s);};
    string(name_.func_name);optional_string(name_.database);optional_string(name_.catalog);
    mix(input_param_.has_value());if(input_param_)for(const auto &f:input_param_->fields)mix(f.hash_code());
    mix(return_type_.index());
    if (const auto type=std::get_if<AnnotatedType>(&return_type_)) {mix(type->native_type.Hash());mix(type_annotations_hash(type->annotations));}
    else for(const auto &f:std::get<PlanSchema>(return_type_).fields)mix(f.hash_code());
    optional_string(expr_text_);optional_string(query_text_);optional_string(comment_);optional_string(owner_);
    mix(deterministic_?(*deterministic_?2:1):0);mix(contains_sql_?(*contains_sql_?2:1):0);mix(is_table_func_);mix(static_cast<size_t>(create_time_ms_));
    for(const auto &p:properties_){string(p.first);string(p.second);}return h;
}
} // namespace lemo::catalyst
