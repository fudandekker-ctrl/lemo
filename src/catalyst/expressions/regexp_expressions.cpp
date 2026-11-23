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
#include "cspark/catalyst/expressions/regexp_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"

namespace cspark::catalyst {
namespace {
// Display only: keep Java's full 16-bit Char identity in the tree. An isolated
// surrogate cannot be rendered as a native UTF-8 SQL string without changing it.
std::string escape_utf8(char16_t value) {
    if (value >= 0xd800 && value <= 0xdfff)
        throw std::invalid_argument("Like SQL display does not support a surrogate escape character");
    if (value < 0x80) return std::string(1, static_cast<char>(value));
    if (value < 0x800) return {static_cast<char>(0xc0 | (value >> 6)), static_cast<char>(0x80 | (value & 0x3f))};
    return {static_cast<char>(0xe0 | (value >> 12)), static_cast<char>(0x80 | ((value >> 6) & 0x3f)),
        static_cast<char>(0x80 | (value & 0x3f))};
}
std::string pattern_sql(const MultiLikeBase::Patterns::value_type &pattern) {
    return pattern ? Literal(duckdb::Value(*pattern)).sql() : "NULL";
}
std::string patterns_sql(const MultiLikeBase::Patterns &patterns) {
    std::string result;
    for (const auto &pattern : patterns) {
        if (!result.empty()) result += ", ";
        result += pattern_sql(pattern);
    }
    return result;
}

}

bool Like::binding_matches_input() const {
    return function_ && children_resolved() && function_->escape_char() == escape_char_ &&
        function_->result_type().native_type.EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN) &&
        function_->input_types() == std::vector<AnnotatedType>{{left()->data_type(), left()->type_annotations()},
            {right()->data_type(), right()->type_annotations()}};
}
std::shared_ptr<const Like> Like::with_native_definition(Definition function) const {
    auto result = CurrentOrigin::with_origin(origin(), [&] {
        return std::make_shared<Like>(left(), right(), escape_char_, std::move(function));
    });
    result->copy_tags_from(*this);
    return result;
}
bool Like::nullable() const {
    return StringRegexExpression::nullable() || (function_ && (!binding_matches_input() || function_->result_nullable()));
}
bool Like::deterministic() const {
    return StringRegexExpression::deterministic() && (!function_ || (binding_matches_input() && function_->deterministic()));
}
bool Like::foldable() const { return deterministic() && left()->foldable() && right()->foldable(); }
bool Like::throwable() const {
    return !binding_matches_input() || function_->throwable() || left()->throwable() || right()->throwable();
}
size_t Like::parameter_hash() const {
    return std::hash<char16_t>{}(escape_char_) ^ (function_ ? function_->hash_code() : 0);
}
bool MultiLikeBase::binding_matches_input() const {
    return function_ && child()->resolved() && function_->patterns() == patterns_ &&
        function_->matches_all() == bool(dynamic_cast<const LikeAllBase *>(this)) &&
        function_->is_not_specified() == is_not_specified() &&
        function_->result_type().native_type.EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN) &&
        function_->input_types() == std::vector<AnnotatedType>{{child()->data_type(), child()->type_annotations()}};
}
std::shared_ptr<const MultiLikeBase> MultiLikeBase::with_native_definition(Definition function) const {
    auto result = CurrentOrigin::with_origin(origin(), [&] { return rebuild(child(), patterns_, std::move(function)); });
    result->copy_tags_from(*this);
    return result;
}
bool MultiLikeBase::deterministic() const {
    return Base::deterministic() && (!function_ || (binding_matches_input() && function_->deterministic()));
}
bool MultiLikeBase::foldable() const { return deterministic() && child()->foldable(); }
bool MultiLikeBase::throwable() const {
    return !binding_matches_input() || function_->throwable() || child()->throwable();
}

std::string Like::simple_string(size_t fields) const {
    auto result = left()->simple_string(fields) + " LIKE " + right()->simple_string(fields);
    if (escape_char_ != u'\\') result += " ESCAPE " + Literal(duckdb::Value(escape_utf8(escape_char_))).sql();
    return result;
}
std::string Like::arg_string(size_t fields) const {
    return left()->simple_string(fields) + ", " + right()->simple_string(fields) + ", " +
        std::to_string(static_cast<uint16_t>(escape_char_));
}
std::string Like::sql() const {
    auto result = left()->sql() + " LIKE " + right()->sql();
    if (escape_char_ != u'\\') result += " ESCAPE " + Literal(duckdb::Value(escape_utf8(escape_char_))).sql();
    return result;
}
std::string Like::code_arguments() const {
    return left()->as_code() + ", " + right()->as_code() + ", " +
        std::to_string(static_cast<uint16_t>(escape_char_));
}
AnyTreeNode::JsonFields Like::json_fields() const {
    return {{"left", left()->to_json()}, {"right", right()->to_json()},
        {"escapeChar", std::to_string(static_cast<uint16_t>(escape_char_))}};
}
Expression::Ptr Like::copy_with_children(Children children) const {
    if (children.size() != 2) throw std::invalid_argument("Like arity");
    return std::make_shared<Like>(children[0], children[1], escape_char_, function_);
}
bool Like::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const Like &>(expression);
    return escape_char_ == other.escape_char_ && bool(function_) == bool(other.function_) &&
        (!function_ || function_->equals(*other.function_));
}

std::shared_ptr<const MultiLikeBase> MultiLikeBase::with_new_patterns(Patterns patterns) const {
    auto result = CurrentOrigin::with_origin(origin(), [&] { return rebuild(child(), std::move(patterns), function_); });
    result->copy_tags_from(*this);
    return result;
}
std::string MultiLikeBase::arg_string(size_t fields) const {
    return child()->simple_string(fields) + ", [" + patterns_sql(patterns_) + ']';
}
std::string MultiLikeBase::code_arguments() const {
    std::string result = child()->as_code() + ", [";
    for (size_t i = 0; i < patterns_.size(); ++i) {
        if (i) result += ", ";
        result += patterns_[i] ? quote_json(*patterns_[i]) : "null";
    }
    return result + ']';
}
AnyTreeNode::JsonFields MultiLikeBase::json_fields() const {
    std::string patterns = "[";
    for (size_t i = 0; i < patterns_.size(); ++i) {
        if (i) patterns += ',';
        patterns += patterns_[i] ? quote_json(*patterns_[i]) : "null";
    }
    return {{"child", child()->to_json()}, {"patterns", patterns + ']'}};
}
Expression::Ptr MultiLikeBase::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("MultiLike arity");
    return rebuild(children[0], patterns_, function_);
}
bool MultiLikeBase::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const MultiLikeBase &>(expression);
    return patterns_ == other.patterns_ && bool(function_) == bool(other.function_) &&
        (!function_ || function_->equals(*other.function_));
}
size_t MultiLikeBase::parameter_hash() const {
    size_t result = patterns_.size() ^ (function_ ? function_->hash_code() : 0);
    for (const auto &pattern : patterns_) {
        const auto value = pattern ? std::hash<std::string>{}(*pattern) : size_t{0};
        result ^= value + (result << 6) + (result >> 2);
        result ^= std::hash<bool>{}(pattern.has_value()) + (result << 6) + (result >> 2);
    }
    return result;
}
} // namespace cspark::catalyst
