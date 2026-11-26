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
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/util/pretty_expression.hpp"
#include "lemo/catalyst/util/attribute_name_parser.hpp"
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/catalyst/table_identifier.hpp"
#include <cmath>
#include <iomanip>
#include <limits>
#include <locale>
#include <sstream>
namespace lemo::catalyst {
AnalysisException QueryCompilationErrors::up_cast_failure_error(const std::string &from_string, const Expression &from,
    const duckdb::LogicalType &to, const std::vector<std::string> &path) {
    std::string details = "The type path of the target object is:\n";
    for (size_t i = 0; i < path.size(); ++i) { if (i) details += '\n'; details += path[i]; }
    details += "\nYou can either add an explicit cast to the input data or choose a higher precision type of the field in the target object";
    return {"CANNOT_UP_CAST_DATATYPE", "42846", {{"expression", from_string}, {"sourceType", "\"" + from.data_type().ToString() + "\""},
        {"targetType", "\"" + to.ToString() + "\""}, {"details", details}}, CurrentOrigin::get(), "Cannot up cast " + from_string + " from \"" + from.data_type().ToString() + "\" to \"" + to.ToString() + "\".\n" + details};
}
AnalysisException QueryCompilationErrors::cannot_assign_event_time_column() {
    return {"CANNOT_ASSIGN_EVENT_TIME_COLUMN_WITHOUT_WATERMARK","42611",{},CurrentOrigin::get(),
        "Watermark needs to be defined to reassign event time column. Failed to find watermark definition in the streaming query."};
}

AnalysisException QueryCompilationErrors::alias_number_not_match_column_number_error(size_t names, size_t output, const Origin &origin) {
    return {"ASSIGNMENT_ARITY_MISMATCH", "42802", {{"numExpr", std::to_string(names)}, {"numTarget", std::to_string(output)}},
        origin, "Number of column aliases does not match source output"};
}
namespace {
std::string grouping_expr_names(const Expression::Children &expressions) {
    std::string result;
    for (const auto &expression : expressions) { if (!result.empty()) result += ","; result += expression->simple_string(); }
    return result;
}
}
AnalysisException QueryCompilationErrors::grouping_id_mismatch_error(const GroupingID &grouping, const Expression::Children &groups) {
    return {"GROUPING_ID_COLUMN_MISMATCH", "42803", {{"groupingIdColumn", grouping_expr_names(grouping.group_by_exprs().to_vector())},
        {"groupByColumns", grouping_expr_names(groups)}}, CurrentOrigin::get(), "Grouping ID columns do not match group by columns"};
}
AnalysisException QueryCompilationErrors::grouping_col_invalid_error(const Expression &column, const Expression::Children &groups) {
    return {"GROUPING_COLUMN_MISMATCH", "42803", {{"grouping", column.simple_string()}, {"groupingColumns", grouping_expr_names(groups)}},
        CurrentOrigin::get(), "Grouping column is not a grouping key"};
}
AnalysisException QueryCompilationErrors::grouping_size_too_large_error(size_t limit) {
    return {"GROUPING_SIZE_LIMIT_EXCEEDED", "54000", {{"maxSize", std::to_string(limit)}}, CurrentOrigin::get(), "Too many grouping keys"};
}
AnalysisException QueryCompilationErrors::select_expr_not_in_group_by_error(const Expression &expression, const std::vector<PlanningBorrow<const Alias>> &aliases) {
    std::string names = "List(";
    for (size_t i = 0; i < aliases.size(); ++i) { if (i) names += ", "; names += aliases[i]->simple_string(); }
    return {"_LEGACY_ERROR_TEMP_1005", "", {{"expr", expression.simple_string()}, {"groupByAliases", names + ')'}},
        CurrentOrigin::get(), "Selected grouping expression is not a grouping key"};
}
AnalysisException QueryCompilationErrors::grouping_must_with_grouping_sets_or_cube_or_rollup_error() {
    return {"UNSUPPORTED_GROUPING_EXPRESSION", "42K0E", {}, CurrentOrigin::get(), "grouping()/grouping_id() can only be used with GroupingSets/Cube/Rollup"};
}
AnalysisException QueryCompilationErrors::cannot_specify_window_frame_error(const std::string &name) {
    return {"_LEGACY_ERROR_TEMP_1035", "", {{"prettyName", name}}, CurrentOrigin::get(), "Cannot specify window frame for " + name};
}
AnalysisException QueryCompilationErrors::window_frame_not_match_required_frame_error(const Expression &frame, const Expression &required) {
    return {"_LEGACY_ERROR_TEMP_1036", "", {{"wf", frame.simple_string()}, {"required", required.simple_string()}},
        CurrentOrigin::get(), "Window frame must match required frame"};
}
AnalysisException QueryCompilationErrors::window_function_with_window_frame_not_ordered_error(const Expression &function) {
    return {"_LEGACY_ERROR_TEMP_1037", "", {{"wf", function.simple_string()}}, CurrentOrigin::get(), "Window function requires window to be ordered"};
}
AnalysisException QueryCompilationErrors::nested_generator_error(const Expression &expression) {
    return {"UNSUPPORTED_GENERATOR.NESTED_IN_EXPRESSIONS", "42K0E", {{"expression", std::string("\"") + to_pretty_sql(expression.self()) + "\""}},
        CurrentOrigin::get(), "Generator nested in an expression"};
}
AnalysisException QueryCompilationErrors::more_than_one_generator_error(const Expression::Children &expressions) {
    std::string generators;
    for (const auto &expression : expressions) { if (!generators.empty()) generators += ", "; generators += std::string("\"") + to_pretty_sql(expression) + "\""; }
    return {"UNSUPPORTED_GENERATOR.MULTI_GENERATOR", "42K0E", {{"num", std::to_string(expressions.size())}, {"generators", generators}},
        CurrentOrigin::get(), "More than one generator in aggregate select"};
}
AnalysisException QueryCompilationErrors::generator_outside_select_error(const LogicalPlan &plan, size_t max_to_string_fields) {
    return {"UNSUPPORTED_GENERATOR.OUTSIDE_SELECT", "42K0E", {{"plan", plan.simple_string(max_to_string_fields)}},
        CurrentOrigin::get(), "Generator outside SELECT"};
}
AnalysisException QueryCompilationErrors::aliases_number_not_match_udtf_output_error(size_t expected_size, const std::string &names) {
    return {"UDTF_ALIAS_NUMBER_MISMATCH", "42802", {{"aliasesSize", std::to_string(expected_size)}, {"aliasesNames", names}},
        CurrentOrigin::get(), "Alias count does not match generator output"};
}
AnalysisException QueryCompilationErrors::order_by_position_range_error(int32_t index, size_t size, const Origin &origin) {
    return {"ORDER_BY_POS_OUT_OF_RANGE", "42805", {{"index", std::to_string(index)}, {"size", std::to_string(size)}},
        origin, "ORDER BY position is outside the select list"};
}
AnalysisException QueryCompilationErrors::group_by_position_range_error(int32_t index, size_t size) {
    return {"GROUP_BY_POS_OUT_OF_RANGE", "42805", {{"index", std::to_string(index)}, {"size", std::to_string(size)}},
        CurrentOrigin::get(), "GROUP BY position is outside the select list"};
}
AnalysisException QueryCompilationErrors::group_by_position_refers_to_aggregate_function_error(int32_t index, const Expression &expression) {
    return {"GROUP_BY_POS_AGGREGATE", "42903", {{"index", std::to_string(index)}, {"aggExpr", expression.sql()}},
        CurrentOrigin::get(), "GROUP BY position refers to an aggregate expression"};
}
namespace {
std::string to_sql_id(std::vector<std::string> parts) {
    if (parts.size() > 1 && parts.front() == "__auto_generated_subquery_name") parts.erase(parts.begin());
    return quote_resolution_name(parts);
}
std::string to_sql_id(const std::string &parts) { return to_sql_id(AttributeNameParser::parse_attribute_name(parts)); }
std::string metadata_text(const Metadata &);
template<class T> std::string metadata_value_text(const T &value) {
    if constexpr (std::is_same_v<T, std::monostate>) return "null";
    else if constexpr (std::is_same_v<T, bool>) return value ? "true" : "false";
    else if constexpr (std::is_same_v<T, int64_t>) return std::to_string(value);
    else if constexpr (std::is_same_v<T, double>) {
        if (std::isnan(value)) return "\"NaN\"";
        if (std::isinf(value)) return value < 0 ? "\"-Infinity\"" : "\"Infinity\"";
        std::ostringstream text;
        text.imbue(std::locale::classic());
        text << std::setprecision(std::numeric_limits<double>::max_digits10) << value;
        return text.str();
    } else if constexpr (std::is_same_v<T, std::string>) return LogicalPlan::quote_json(value);
    else if constexpr (std::is_same_v<T, Metadata>) return metadata_text(value);
    else {
        std::string text = "[";
        for (size_t i = 0; i < value.size(); ++i) {
            if (i) text += ',';
            // vector<bool> exposes proxies; materialize only this metadata bit.
            text += metadata_value_text(static_cast<typename T::value_type>(value[i]));
        }
        return text + ']';
    }
}
std::string metadata_text(const Metadata &metadata) {
    std::string text = "{";
    bool comma = false;
    for (const auto &[key, value] : metadata.entries()) {
        if (comma) text += ',';
        comma = true;
        text += LogicalPlan::quote_json(key) + ':' + std::visit([](const auto &item) {
            return metadata_value_text(item);
        }, value.value);
    }
    return text + '}';
}
std::string schema_text(const PlanSchema &schema) {
    std::string text;
    for (const auto &field : schema.fields) {
        if (!text.empty()) text += ',';
        text += '(' + field.name + ',' + field.data_type.ToString() + ',' +
            (field.nullable ? "true" : "false") + ',' + metadata_text(field.metadata) + ')';
    }
    return text;
}
} // namespace
AnalysisException QueryCompilationErrors::window_aggregate_function_with_filter_not_supported_error() {
    return {"_LEGACY_ERROR_TEMP_1030", "", {}, CurrentOrigin::get(), "Window aggregate FILTER is not supported"};
}
AnalysisException QueryCompilationErrors::window_function_inside_aggregate_function_not_allowed_error() {
    return {"_LEGACY_ERROR_TEMP_1031", "", {}, CurrentOrigin::get(), "Window function inside aggregate function is not allowed"};
}
AnalysisException QueryCompilationErrors::expression_without_window_expression_error(const Expression &expression) {
    return {"_LEGACY_ERROR_TEMP_1032", "", {{"expr", expression.simple_string()}}, CurrentOrigin::get(), "Expression has no window expression"};
}
AnalysisException QueryCompilationErrors::expression_with_multi_window_expressions_error(const Expression &expression, const Expression::Children &specs) {
    std::string descriptions = "[";
    for (size_t i = 0; i < specs.size(); ++i) { if (i) descriptions += ", "; descriptions += specs[i]->simple_string(); }
    return {"_LEGACY_ERROR_TEMP_1033", "", {{"expr", expression.simple_string()}, {"distinctWindowSpec", descriptions + ']'}},
        CurrentOrigin::get(), "Expression contains multiple window specifications"};
}
AnalysisException QueryCompilationErrors::window_function_not_allowed_error(const std::string &clause) {
    return {"_LEGACY_ERROR_TEMP_1034", "", {{"clauseName", clause}}, CurrentOrigin::get(), "Window function is not allowed inside " + clause};
}
AnalysisException QueryCompilationErrors::lateral_column_alias_in_agg_with_window_and_having_unsupported_error(const std::vector<std::string> &parts) {
    return {"UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_WITH_WINDOW_AND_HAVING", "0A000", {{"lca", to_sql_id(parts)}},
        CurrentOrigin::get(), "Lateral column alias with aggregate, window and HAVING is not supported"};
}
AnalysisException QueryCompilationErrors::unresolved_using_col_for_join_error(const std::string &name,
        const std::vector<std::string> &suggestions, const std::string &side) {
    std::string suggestion;
    for (size_t i = 0; i < suggestions.size(); ++i) { if (i) suggestion += ", "; suggestion += to_sql_id(suggestions[i]); }
    return {"UNRESOLVED_USING_COLUMN_FOR_JOIN", "42703", {{"colName", to_sql_id(name)}, {"side", side}, {"suggestion", suggestion}},
        CurrentOrigin::get(), "USING column cannot be resolved on " + side + " side"};
}
AnalysisException QueryCompilationErrors::missing_catalog_ability_error(const std::string &plugin, const std::string &ability) {
    return AnalysisException("_LEGACY_ERROR_TEMP_1184", "", {{"plugin", plugin}, {"ability", ability}}, Origin{},
        "Catalog " + plugin + " does not support " + ability);
}
AnalysisException QueryCompilationErrors::unresolved_routine_error(const std::vector<std::string> &name,
    const std::vector<std::string> &search_path, const Origin &origin) {
    std::string path = "[";
    for (const auto &part : search_path) { if (path.size() > 1) path += ", "; path += to_sql_id(part); }
    path += ']';
    return AnalysisException("UNRESOLVED_ROUTINE", "42883", {{"routineName", to_sql_id(name)}, {"searchPath", path}},
        origin, "Cannot resolve routine " + to_sql_id(name) + " on search path " + path + ".");
}
AnalysisException QueryCompilationErrors::unresolved_routine_error(const FunctionIdentifier &name, const std::vector<std::string> &search_path) {
    std::string path = "[";
    for (const auto &part : search_path) { if (path.size() > 1) path += ", "; path += to_sql_id(part); }
    path += ']';
    return AnalysisException("UNRESOLVED_ROUTINE", "42883", {{"routineName", to_sql_id(name.func_name)}, {"searchPath", path}},
        Origin{}, "Cannot resolve routine " + to_sql_id(name.func_name) + " on search path " + path + ".");
}
AnalysisException QueryCompilationErrors::join_strategy_hint_parameter_not_supported_error(const Expression &unsupported) {
    return AnalysisException("_LEGACY_ERROR_TEMP_1046", "",
        {{"unsupported", AnyTreeNode::quote_json(unsupported.sql())}, {"class", unsupported.node_name()}},
        Origin{}, "Join strategy hint parameter should be an identifier or string");
}
AnalysisException QueryCompilationErrors::invalid_hint_parameter_error(const std::string &name, const Expression::Children &invalid) {
    std::string parameters;
    for (const auto &e : invalid) { if (!parameters.empty()) parameters += ", "; parameters += AnyTreeNode::quote_json(e->sql()); }
    return AnalysisException("_LEGACY_ERROR_TEMP_1047", "", {{"hintName", name}, {"invalidParams", parameters}},
        Origin{}, "Invalid hint parameters: " + parameters);
}
AnalysisException QueryCompilationErrors::invalid_coalesce_hint_parameter_error(const std::string &name) {
    return AnalysisException("_LEGACY_ERROR_TEMP_1048", "", {{"hintName", name}}, Origin{},
        name + " Hint expects a partition number as a parameter");
}
AnalysisException QueryCompilationErrors::invalid_repartition_expressions_error(const Expression::Children &sorts) {
    std::string parameters = "[";
    for (const auto &e : sorts) { if (parameters.size() > 1) parameters += ", "; parameters += e->simple_string(); }
    return AnalysisException("_LEGACY_ERROR_TEMP_1127", "", {{"sortOrders", parameters + ']'}}, Origin{},
        "For range partitioning use REPARTITION_BY_RANGE instead");
}
AnalysisException QueryCompilationErrors::window_specification_not_defined_error(const std::string &name) {
    return AnalysisException("MISSING_WINDOW_SPECIFICATION", "42P20",
        {{"windowName", name}, {"docroot", "https://spark.apache.org/docs/latest"}}, Origin{}, "Window specification is not defined: " + name);
}
AnalysisException QueryCompilationErrors::ambiguous_relation_alias_name_in_nested_cte_error(const std::string &name) {
    return AnalysisException("AMBIGUOUS_ALIAS_IN_NESTED_CTE", "42KD0",
        {{"name", quote_resolution_name({name})}, {"config", "\"spark.sql.legacy.ctePrecedencePolicy\""},
         {"docroot", "https://spark.apache.org/docs/latest"}}, Origin{}, "Ambiguous alias in nested CTE: " + name);
}
PlanningFailure::Ptr QueryCompilationErrors::fixed_point_failed_single_pass_succeeded(
    PlanningOwnerAccess &access, const LogicalPlan::Ptr &single_pass, PlanningFailure::Ptr fixed_point_exception) {
    const AnalysisException error("HYBRID_ANALYZER_EXCEPTION.FIXED_POINT_FAILED_SINGLE_PASS_SUCCEEDED", "XX000",
        {{"singlePassOutput", single_pass->tree_string()}}, Origin{},
        "Fixed-point resolution failed, but single-pass resolution succeeded.");
    auto fields = PlanningFailureValue::from_exception(error);
    if (!fields) throw std::logic_error("hybrid analyzer diagnostic lost AnalysisException identity");
    auto failure = PlanningFailure::from_fields(access, std::move(*fields), {}, std::move(fixed_point_exception),
        {PlanningFailureKind::Analysis, [](PlanningFailureHandle handle) { throw AnalysisException(std::move(handle)); }});
    return ExtendedAnalysisException::annotate(access, std::move(failure), single_pass);
}
AnalysisException QueryCompilationErrors::hybrid_analyzer_output_schema_comparison_mismatch(
    const PlanSchema &fixed_point, const PlanSchema &single_pass) {
    return AnalysisException("HYBRID_ANALYZER_EXCEPTION.OUTPUT_SCHEMA_COMPARISON_MISMATCH", "XX000",
        {{"fixedPointOutputSchema", schema_text(fixed_point)}, {"singlePassOutputSchema", schema_text(single_pass)}},
        Origin{}, "Output schemas of fixed-point and single-pass analyzers do not match.");
}
AnalysisException QueryCompilationErrors::hybrid_analyzer_logical_plan_comparison_mismatch(
    const LogicalPlan::Ptr &fixed_point, const LogicalPlan::Ptr &single_pass) {
    return AnalysisException("HYBRID_ANALYZER_EXCEPTION.LOGICAL_PLAN_COMPARISON_MISMATCH", "XX000",
        {{"fixedPointOutput", fixed_point->tree_string()}, {"singlePassOutput", single_pass->tree_string()}},
        Origin{}, "Outputs of fixed-point and single-pass analyzers do not match.");
}
AnalysisException QueryCompilationErrors::view_depth_exceeds_max_resolution_depth_error(const TableIdentifier &identifier,
        int32_t maximum, const LogicalPlan &plan) {
    return {"VIEW_EXCEED_MAX_NESTED_DEPTH", "", {{"viewName", quote_resolution_name(identifier.name_parts())},
        {"maxNestedDepth", std::to_string(maximum)}}, plan.origin(), "View exceeds maximum nested resolution depth"};
}
namespace {
std::string source_ordinal_number(size_t value) {
    if (value == 0) return "first";
    if (value == 1) return "second";
    if (value == 2) return "third";
    return std::to_string(value + 1) + "th";
}
std::string source_sql_statement(std::string statement) {
    for (auto &c : statement) if (c >= 'a' && c <= 'z') c -= 'a' - 'A';
    return statement;
}
}
AnalysisException QueryCompilationErrors::num_columns_mismatch(const std::string &operation, size_t expected,
        size_t invalid_ordinal, size_t actual, const Origin &origin) {
    return {"NUM_COLUMNS_MISMATCH", "42826", {{"operator", source_sql_statement(operation)}, {"firstNumColumns", std::to_string(expected)},
        {"invalidOrdinalNum", source_ordinal_number(invalid_ordinal)}, {"invalidNumColumns", std::to_string(actual)}}, origin,
        "Set operation inputs have different numbers of columns"};
}
AnalysisException QueryCompilationErrors::incompatible_column_type_error(const std::string &operation, size_t column,
        size_t table, const duckdb::LogicalType &left, const duckdb::LogicalType &right, const std::string &hint, const Origin &origin) {
    return {"INCOMPATIBLE_COLUMN_TYPE", "42825", {{"operator", source_sql_statement(operation)},
        {"columnOrdinalNumber", source_ordinal_number(column)}, {"tableOrdinalNumber", source_ordinal_number(table)},
        {"dataType1", "\"" + left.ToString() + "\""}, {"dataType2", "\"" + right.ToString() + "\""}, {"hint", hint}}, origin,
        "Set operation inputs have incompatible column types"};
}
AnalysisException QueryCompilationErrors::ordinal_out_of_bounds_error(int32_t ordinal, const LogicalPlan::Attributes &attributes) {
    std::string names;
    for (const auto &attr : attributes) {
        if (!names.empty()) names += ", ";
        names += to_sql_id(attr->name());
    }
    return {"COLUMN_ORDINAL_OUT_OF_BOUNDS", "22003", {{"ordinal", std::to_string(ordinal)},
        {"attributesLength", std::to_string(attributes.size())}, {"attributes", names}},
        CurrentOrigin::get(), "Column ordinal out of bounds"};
}
AnalysisException QueryCompilationErrors::incompatible_view_schema_change_error(const std::string &view, const std::string &column,
        int32_t expected, const LogicalPlan::Attributes &actual, const std::optional<std::string> &ddl) {
    std::string names = "[";
    for (size_t i = 0; i < actual.size(); ++i) { if (i) names += ','; names += actual[i]->name(); }
    names += ']';
    return {"INCOMPATIBLE_VIEW_SCHEMA_CHANGE", "51024", {{"viewName", view}, {"colName", column},
        {"expectedNum", std::to_string(expected)}, {"actualCols", names}, {"suggestion", ddl.value_or("CREATE OR REPLACE TEMPORARY VIEW")}},
        CurrentOrigin::get(), "Incompatible view schema change"};
}
AnalysisException QueryCompilationErrors::cannot_resolve_data_frame_column(const Expression &expression) {
    return {"CANNOT_RESOLVE_DATAFRAME_COLUMN", "42704", {{"name", "\"" + to_pretty_sql(expression.self()) + "\""}},
        expression.origin(), "Cannot resolve dataframe column"};
}
AnalysisException QueryCompilationErrors::ambiguous_column_references(const Expression &expression) {
    return {"AMBIGUOUS_COLUMN_REFERENCE", "42702", {{"name", "\"" + to_pretty_sql(expression.self()) + "\""}},
        expression.origin(), "Ambiguous dataframe column reference"};
}
} // namespace lemo::catalyst
