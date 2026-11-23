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
ExpressionInfo::ExpressionInfo(std::optional<std::string> cls, std::optional<std::string> db, std::string name,
    std::optional<std::string> usage, std::string arguments, std::string examples, std::string note,
    std::string group, std::string since, std::string deprecated, std::string source)
    : class_name_(std::move(cls)), db_(std::move(db)), usage_(std::move(usage)), name_(std::move(name)),
      arguments_(std::move(arguments)), examples_(std::move(examples)), note_(std::move(note)), group_(std::move(group)),
      since_(std::move(since)), deprecated_(std::move(deprecated)), source_(std::move(source)), extended_(arguments_ + examples_) {
    if (!examples_.empty() && examples_.find("    Examples:") == std::string::npos) throw std::invalid_argument("ExpressionInfo examples require Examples heading");
    if (extended_.empty()) extended_ = "\n    No example/argument for _FUNC_.\n";
    if (!note_.empty()) {
        if (!formatted_note(note_)) throw ExpressionInfoError("_LEGACY_ERROR_TEMP_3201", {{"exprName", name_}, {"note", note_}});
        extended_ += "\n    Note:\n      " + java_trim(note_) + "\n";
    }
    if (!group_.empty() && !groups.count(group_)) throw ExpressionInfoError("_LEGACY_ERROR_TEMP_3202", {{"exprName", name_}, {"validGroups", set_text(groups)}, {"group", group_}});
    if (!source_.empty() && !sources.count(source_)) throw ExpressionInfoError("_LEGACY_ERROR_TEMP_3203", {{"exprName", name_}, {"validSources", set_text(sources)}, {"source", source_}});
    if (!since_.empty()) {
        const auto first = since_.substr(0, since_.find('.'));
        size_t offset = !first.empty() && (first[0] == '+' || first[0] == '-') ? 1 : 0;
        if (offset == first.size()) throw std::invalid_argument("invalid ExpressionInfo since major");
        for (size_t i = offset; i < first.size(); ++i) if (first[i] < '0' || first[i] > '9') throw std::invalid_argument("invalid ExpressionInfo since major");
        size_t count = 0; const auto major = std::stoll(first, &count);
        if (major < std::numeric_limits<int32_t>::min() || major > std::numeric_limits<int32_t>::max()) throw std::out_of_range("ExpressionInfo since major overflow");
        if (major < 0) throw ExpressionInfoError("_LEGACY_ERROR_TEMP_3204", {{"exprName", name_}, {"since", since_}});
        extended_ += "\n    Since: " + since_ + "\n";
    }
    if (!deprecated_.empty()) {
        if (!formatted_note(deprecated_)) throw ExpressionInfoError("_LEGACY_ERROR_TEMP_3205", {{"exprName", name_}, {"deprecated", deprecated_}});
        extended_ += "\n    Deprecated:\n      " + java_trim(deprecated_) + "\n";
    }
}
std::string ExpressionInfo::replace_function_name(const std::optional<std::string> &text) const {
    if (!text) return "N/A.";
    if (text->find("_FUNC_") == std::string::npos) return *text;
    if (name_.find_first_of("$\\") != std::string::npos)
        throw std::logic_error("Unsupported ExpressionInfo Java replacement metacharacters in function name");
    std::string result = *text; size_t offset = 0;
    while ((offset = result.find("_FUNC_", offset)) != std::string::npos) { result.replace(offset, 6, name_); offset += name_.size(); }
    return result;
}
} // namespace cspark::catalyst
