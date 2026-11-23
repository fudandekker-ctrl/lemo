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
#include "cspark/catalyst/trees/origin.hpp"
#include "cspark/catalyst/trees/query_context.hpp"
#include <algorithm>
#include <sstream>
#include <stdexcept>

namespace cspark::catalyst {
namespace {
thread_local Origin current_origin;
std::u16string number(int64_t value) {
    const auto text = std::to_string(value);
    return {text.begin(), text.end()};
}
}
const Origin &CurrentOrigin::get() { return current_origin; }
void CurrentOrigin::set(Origin origin) { current_origin = std::move(origin); }
void CurrentOrigin::reset() { current_origin = {}; }
void CurrentOrigin::set_position(int64_t line, int64_t start) {
    current_origin.line = line;
    current_origin.start_position = start;
}
std::shared_ptr<const QueryContext> Origin::context() const {
    if (stack_trace) return std::make_shared<DataFrameQueryContext>(*stack_trace, foreign_error_context);
    return std::make_shared<SQLQueryContext>(*this);
}
std::vector<std::shared_ptr<const QueryContext>> Origin::get_query_context() const {
    auto value = context();
    const auto *sql = dynamic_cast<const SQLQueryContext *>(value.get());
    if (sql && !sql->is_valid()) return {};
    return {std::move(value)};
}
std::u16string SQLQueryContext::call_site() const {
    throw std::logic_error("SQL query context does not support call_site");
}
DataFrameQueryContext::DataFrameQueryContext(const std::vector<StackTraceElement> &stack_trace,
        const std::optional<std::pair<std::u16string, std::u16string>> &foreign_error_context) {
    if (foreign_error_context) {
        fragment_ = foreign_error_context->first;
        call_site_ = foreign_error_context->second;
        return;
    }
    if (stack_trace.empty()) throw std::invalid_argument("DataFrame stack trace has no call site");
    fragment_ = stack_trace.front().method_name;
    if (fragment_.size() > 1 && fragment_[0] == u'$') fragment_.erase(0, 1);
    for (size_t index = 1; index < stack_trace.size(); ++index) {
        if (index > 1) call_site_ += u'\n';
        call_site_ += stack_trace[index].description;
    }
}
std::u16string DataFrameQueryContext::object_type() const { throw std::logic_error("DataFrame query context does not support object_type"); }
std::u16string DataFrameQueryContext::object_name() const { throw std::logic_error("DataFrame query context does not support object_name"); }
int64_t DataFrameQueryContext::start_index() const { throw std::logic_error("DataFrame query context does not support start_index"); }
int64_t DataFrameQueryContext::stop_index() const { throw std::logic_error("DataFrame query context does not support stop_index"); }
std::u16string DataFrameQueryContext::summary() const {
    return u"== DataFrame ==\n\"" + fragment_ + u"\" was called from\n" + call_site_ + u"\n";
}
bool Origin::valid_sql_context() const {
    return sql_text && start_index && stop_index && *start_index >= 0 &&
        *stop_index >= *start_index && uint64_t(*stop_index) < sql_text->size();
}
std::u16string Origin::sql_fragment() const {
    if (!valid_sql_context()) return {};
    return sql_text->substr(static_cast<size_t>(*start_index), static_cast<size_t>(*stop_index - *start_index + 1));
}
std::u16string Origin::sql_summary() const {
    if (!valid_sql_context()) return {};
    std::u16string output = u"== SQL";
    if (object_type && object_name) output += u" of " + *object_type + u" " + *object_name;
    if (line && start_position) output += u" (line " + number(*line) + u", position " + number(*start_position + 1) + u")";
    output += u" ==\n";
    const auto &text = *sql_text;
    const auto start = *start_index, stop = *stop_index;
    auto line_start = start;
    while (line_start >= 0 && start - line_start <= 32 && text[static_cast<size_t>(line_start)] != u'\n') --line_start;
    const bool prefix = start - line_start > 32;
    auto current = line_start - (prefix ? 3 : 0);
    auto line_stop = stop;
    while (line_stop < static_cast<int64_t>(text.size()) && line_stop - stop <= 32 &&
        text[static_cast<size_t>(line_stop)] != u'\n') ++line_stop;
    const bool suffix = line_stop - stop > 32;
    auto fragment = (prefix ? std::u16string(u"...") : std::u16string()) +
        text.substr(static_cast<size_t>(line_start + 1), static_cast<size_t>(line_stop - line_start - 1)) +
        (suffix ? std::u16string(u"...") : std::u16string());
    size_t begin = 0;
    while (begin < fragment.size()) {
        auto end = fragment.find(u'\n', begin);
        if (end == std::u16string::npos) end = fragment.size();
        output.append(fragment, begin, end - begin);
        output += u'\n';
        ++current;
        for (size_t index = begin; index < end; ++index, ++current) {
            if (current < start) output += u' ';
            else if (current <= stop) output += u'^';
        }
        output += u'\n';
        begin = end + 1;
    }
    return output;
}
} // namespace cspark::catalyst
