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
// Spark 4.0.1 DataTypeErrorsBase.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/errors/data_type_errors_base.hpp"
#include "lemo/catalyst/util/attribute_name_parser.hpp"
#include <cmath>
#include <stdexcept>
namespace lemo::sql::errors {
namespace {
std::string root_upper(std::string text) {
    for (auto &byte : text) {
        if (static_cast<unsigned char>(byte) > 127)
            throw std::logic_error("DataTypeErrorsBase Unicode ROOT uppercase is not implemented (definition-only translation)");
        if (byte >= 'a' && byte <= 'z') byte = char(byte - 'a' + 'A');
    }
    return text;
}
template<class Float> std::string floating_value(Float value) {
    if (std::isnan(value)) return "NaN";
    if (std::isinf(value)) return value > 0 ? "Infinity" : "-Infinity";
    throw std::logic_error("DataTypeErrorsBase finite JVM floating formatting is not implemented (definition-only translation)");
}
}
std::string DataTypeErrorsBase::to_sql_id(const std::string &parts) const {
    return to_sql_id(catalyst::AttributeNameParser::parse_attribute_name(parts));
}
std::string DataTypeErrorsBase::to_sql_id(const std::vector<std::string> &parts) const {
    const size_t first = parts.size() > 1 && parts[0] == "__auto_generated_subquery_name" ? 1 : 0;
    std::string result;
    for (size_t i = first; i < parts.size(); ++i) {
        if (i != first) result += '.';
        result += '`';
        for (char byte : parts[i]) { result += byte; if (byte == '`') result += '`'; }
        result += '`';
    }
    return result;
}
std::string DataTypeErrorsBase::to_sql_stmt(const std::string &text) const { return root_upper(text); }
// QuotingUtils.toSQLConf owns its private wrapper; trait overrides do not affect it.
std::string DataTypeErrorsBase::to_sql_conf(const std::string &text) const { return '"' + text + '"'; }
std::string DataTypeErrorsBase::to_sql_type(const std::string &text) const { return quote_by_default(root_upper(text)); }
std::string DataTypeErrorsBase::to_sql_type(const types::AbstractDataType &) const {
    throw std::logic_error("DataTypeErrorsBase AbstractDataType formatting is not implemented (definition-only translation)");
}
std::string DataTypeErrorsBase::to_sql_value(const std::optional<std::string> &value) const {
    if (!value) return "NULL";
    std::string result = "'";
    for (char byte : *value) { if (byte == '\\' || byte == '\'') result += '\\'; result += byte; }
    return result + '\'';
}
std::string DataTypeErrorsBase::to_sql_value(const unsafe::types::UTF8String &) const {
    throw std::logic_error("DataTypeErrorsBase UTF8String formatting is not implemented (definition-only translation)");
}
std::string DataTypeErrorsBase::to_sql_value(int16_t value) const { return std::to_string(value) + 'S'; }
std::string DataTypeErrorsBase::to_sql_value(int32_t value) const { return std::to_string(value); }
std::string DataTypeErrorsBase::to_sql_value(int64_t value) const { return std::to_string(value) + 'L'; }
std::string DataTypeErrorsBase::to_sql_value(float value) const { return floating_value(value); }
std::string DataTypeErrorsBase::to_sql_value(double value) const { return floating_value(value); }
std::u16string DataTypeErrorsBase::get_summary(const ContextPtr &context) const { return context ? context->summary() : u""; }
std::vector<DataTypeErrorsBase::ContextPtr> DataTypeErrorsBase::get_query_context(const ContextPtr &context) const {
    return context ? std::vector<ContextPtr>{context} : std::vector<ContextPtr>{};
}
std::string DataTypeErrorsBase::to_ds_option(const std::string &text) const { return quote_by_default(text); }
std::string DataTypeErrorsBase::quote_by_default(const std::string &text) const { return '"' + text + '"'; }
} // namespace lemo::sql::errors
