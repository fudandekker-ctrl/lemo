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
#include "cspark/catalyst/expressions/expression_info.hpp"
#include <limits>
#include <cstdint>
#include <set>
namespace cspark::catalyst {
namespace {
const std::set<std::string> groups{"agg_funcs", "array_funcs", "binary_funcs", "bitwise_funcs", "collection_funcs", "predicate_funcs",
    "conditional_funcs", "conversion_funcs", "csv_funcs", "datetime_funcs", "generator_funcs", "hash_funcs", "json_funcs",
    "lambda_funcs", "map_funcs", "math_funcs", "misc_funcs", "string_funcs", "struct_funcs", "window_funcs", "xml_funcs", "table_funcs", "url_funcs", "variant_funcs"};
const std::set<std::string> sources{"built-in", "hive", "python_udf", "scala_udf", "sql_udf", "java_udf", "python_udtf", "internal"};
std::string set_text(const std::set<std::string> &values) {
    std::string result = "[";
    for (const auto &value : values) { if (result.size() > 1) result += ", "; result += value; }
    return result + ']';
}
std::string java_trim(const std::string &text) {
    size_t a = 0, b = text.size();
    while (a < b && static_cast<unsigned char>(text[a]) <= 32) ++a;
    while (b > a && static_cast<unsigned char>(text[b - 1]) <= 32) --b;
    return text.substr(a, b - a);
}
bool formatted_note(const std::string &text) {
    return text.find("    ") != std::string::npos && text.size() >= 2 && text.compare(text.size() - 2, 2, "  ") == 0;
}
}
ExpressionInfo::GCArgs ExpressionInfo::prepare(PlanningOwnerAccess &, std::optional<std::string> cls, std::optional<std::string> db,
        std::string name, std::optional<std::string> usage, std::string arguments, std::string examples, std::string note,
        std::string group, std::string since, std::string deprecated, std::string source) {
    auto extended = arguments + examples;
    if (!examples.empty() && examples.find("    Examples:") == std::string::npos) throw std::invalid_argument("ExpressionInfo examples require Examples heading");
    if (extended.empty()) extended = "\n    No example/argument for _FUNC_.\n";
    if (!note.empty()) {
        if (!formatted_note(note)) throw ExpressionInfoError("_LEGACY_ERROR_TEMP_3201", {{"exprName", name}, {"note", note}});
        extended += "\n    Note:\n      " + java_trim(note) + "\n";
    }
    if (!group.empty() && !groups.count(group)) throw ExpressionInfoError("_LEGACY_ERROR_TEMP_3202", {{"exprName", name}, {"validGroups", set_text(groups)}, {"group", group}});
    if (!source.empty() && !sources.count(source)) throw ExpressionInfoError("_LEGACY_ERROR_TEMP_3203", {{"exprName", name}, {"validSources", set_text(sources)}, {"source", source}});
    if (!since.empty()) {
        const auto first = since.substr(0, since.find('.'));
        size_t offset = !first.empty() && (first[0] == '+' || first[0] == '-') ? 1 : 0;
        if (offset == first.size()) throw std::invalid_argument("invalid ExpressionInfo since major");
        for (size_t i = offset; i < first.size(); ++i) if (first[i] < '0' || first[i] > '9') throw std::invalid_argument("invalid ExpressionInfo since major");
        size_t count = 0; const auto major = std::stoll(first, &count);
        if (major < std::numeric_limits<int32_t>::min() || major > std::numeric_limits<int32_t>::max()) throw std::out_of_range("ExpressionInfo since major overflow");
        if (major < 0) throw ExpressionInfoError("_LEGACY_ERROR_TEMP_3204", {{"exprName", name}, {"since", since}});
        extended += "\n    Since: " + since + "\n";
    }
    if (!deprecated.empty()) {
        if (!formatted_note(deprecated)) throw ExpressionInfoError("_LEGACY_ERROR_TEMP_3205", {{"exprName", name}, {"deprecated", deprecated}});
        extended += "\n    Deprecated:\n      " + java_trim(deprecated) + "\n";
    }
    return {Fields(std::make_tuple(std::move(cls), std::move(db), std::move(usage), std::move(name), std::move(arguments),
        std::move(examples), std::move(note), std::move(group), std::move(since), std::move(deprecated), std::move(source), std::move(extended)))};
}
std::string ExpressionInfo::replace_function_name(const std::optional<std::string> &text) const {
    if (!text) return "N/A.";
    if (text->find("_FUNC_") == std::string::npos) return *text;
    if (fields_.get<3>().find_first_of("$\\") != std::string::npos)
        throw std::logic_error("Unsupported ExpressionInfo Java replacement metacharacters in function name");
    std::string result = *text; size_t offset = 0;
    while ((offset = result.find("_FUNC_", offset)) != std::string::npos) { result.replace(offset, 6, fields_.get<3>()); offset += fields_.get<3>().size(); }
    return result;
}
} // namespace cspark::catalyst
