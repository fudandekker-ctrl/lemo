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
#include "lemo/catalyst/expressions/regexp_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"

namespace lemo::catalyst {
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
    if (!pattern) return "NULL";
    auto access = execution::CurrentAccess::get();
    return NodeFactory<Literal>::make(access, duckdb::Value(*pattern))->sql();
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
    return this->function() && children_resolved() && this->function()->escape_char() == this->escape_char() &&
        this->function()->result_type().native_type.EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN) &&
        this->function()->input_types() == std::vector<AnnotatedType>{{left()->data_type(), left()->type_annotations()},
            {right()->data_type(), right()->type_annotations()}};
}
execution::PlanningBorrow<const Like> Like::with_native_definition(Definition function) const {
    auto access = execution::CurrentAccess::get();
    auto result = CurrentOrigin::with_origin(origin(), [&] {
        return NodeFactory<Like>::make(access, left(), right(), this->escape_char(), std::move(function));
    });
    result->copy_tags_from(*this);
    return result;
}
bool Like::nullable() const {
    return StringRegexExpression::nullable() || (this->function() && (!binding_matches_input() || this->function()->result_nullable()));
}
bool Like::deterministic() const {
    return StringRegexExpression::deterministic() && (!this->function() || (binding_matches_input() && this->function()->deterministic()));
}
bool Like::foldable() const {
    return deterministic() && (!function() || function()->allows_constant_folding()) && left()->foldable() && right()->foldable();
}
bool Like::throwable() const {
    return !binding_matches_input() || this->function()->throwable() || left()->throwable() || right()->throwable();
}
size_t Like::parameter_hash() const {
    return std::hash<char16_t>{}(this->escape_char()) ^ (this->function() ? this->function()->hash_code() : 0);
}
bool MultiLikeBase::binding_matches_input() const {
    return this->function() && child()->resolved() && this->function()->patterns() == this->patterns() &&
        this->function()->matches_all() == bool(dynamic_cast<const LikeAllBase *>(this)) &&
        this->function()->is_not_specified() == is_not_specified() &&
        this->function()->result_type().native_type.EqualsIncludingCollation(duckdb::LogicalType::BOOLEAN) &&
        this->function()->input_types() == std::vector<AnnotatedType>{{child()->data_type(), child()->type_annotations()}};
}
execution::PlanningBorrow<const MultiLikeBase> MultiLikeBase::with_native_definition(Definition function) const {
    auto result = CurrentOrigin::with_origin(origin(), [&] { return rebuild(child(), this->patterns(), std::move(function)); });
    result->copy_tags_from(*this);
    return result;
}
bool MultiLikeBase::deterministic() const {
    return Base::deterministic() && (!this->function() || (binding_matches_input() && this->function()->deterministic()));
}
bool MultiLikeBase::foldable() const { return deterministic() && child()->foldable(); }
bool MultiLikeBase::throwable() const {
    return !binding_matches_input() || this->function()->throwable() || child()->throwable();
}

std::string Like::simple_string(int32_t fields) const {
    auto result = left()->simple_string(fields) + " LIKE " + right()->simple_string(fields);
    if (this->escape_char() != u'\\') {
        auto access = execution::CurrentAccess::get();
        result += " ESCAPE " + NodeFactory<Literal>::make(access, duckdb::Value(escape_utf8(this->escape_char())))->sql();
    }
    return result;
}
std::string Like::arg_string(int32_t fields) const {
    return left()->simple_string(fields) + ", " + right()->simple_string(fields) + ", " +
        std::to_string(static_cast<uint16_t>(this->escape_char()));
}
std::string Like::sql() const {
    auto result = left()->sql() + " LIKE " + right()->sql();
    if (this->escape_char() != u'\\') {
        auto access = execution::CurrentAccess::get();
        result += " ESCAPE " + NodeFactory<Literal>::make(access, duckdb::Value(escape_utf8(this->escape_char())))->sql();
    }
    return result;
}
std::string Like::code_arguments() const {
    return left()->as_code() + ", " + right()->as_code() + ", " +
        std::to_string(static_cast<uint16_t>(this->escape_char()));
}
AnyTreeNode::JsonFields Like::json_fields() const {
    return {{"left", left()->to_json()}, {"right", right()->to_json()},
        {"escapeChar", std::to_string(static_cast<uint16_t>(this->escape_char()))}};
}
Expression::Ptr Like::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size() != 2) throw std::invalid_argument("Like arity");
    return NodeFactory<Like>::make(access, children[0], children[1], this->escape_char(), this->function());
}
bool Like::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const Like &>(expression);
    return this->escape_char() == other.escape_char() && bool(this->function()) == bool(other.function()) &&
        (!this->function() || this->function()->equals(*other.function()));
}

execution::PlanningBorrow<const MultiLikeBase> MultiLikeBase::with_new_patterns(Patterns patterns) const {
    auto result = CurrentOrigin::with_origin(origin(), [&] { return rebuild(child(), std::move(patterns), this->function()); });
    result->copy_tags_from(*this);
    return result;
}
std::string MultiLikeBase::arg_string(int32_t fields) const {
    return child()->simple_string(fields) + ", [" + patterns_sql(this->patterns()) + ']';
}
std::string MultiLikeBase::code_arguments() const {
    std::string result = child()->as_code() + ", [";
    for (size_t i = 0; i < this->patterns().size(); ++i) {
        if (i) result += ", ";
        result += this->patterns()[i] ? quote_json(*this->patterns()[i]) : "null";
    }
    return result + ']';
}
AnyTreeNode::JsonFields MultiLikeBase::json_fields() const {
    std::string patterns = "[";
    for (size_t i = 0; i < this->patterns().size(); ++i) {
        if (i) patterns += ',';
        patterns += this->patterns()[i] ? quote_json(*this->patterns()[i]) : "null";
    }
    return {{"child", child()->to_json()}, {"patterns", patterns + ']'}};
}
Expression::Ptr MultiLikeBase::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("MultiLike arity");
    return rebuild(children[0], this->patterns(), this->function());
}
bool MultiLikeBase::same_parameters(const Expression &expression) const {
    const auto &other = static_cast<const MultiLikeBase &>(expression);
    return this->patterns() == other.patterns() && bool(this->function()) == bool(other.function()) &&
        (!this->function() || this->function()->equals(*other.function()));
}
size_t MultiLikeBase::parameter_hash() const {
    size_t result = this->patterns().size() ^ (this->function() ? this->function()->hash_code() : 0);
    for (const auto &pattern : this->patterns()) {
        const auto value = pattern ? std::hash<std::string>{}(*pattern) : size_t{0};
        result ^= value + (result << 6) + (result >> 2);
        result ^= std::hash<bool>{}(pattern.has_value()) + (result << 6) + (result >> 2);
    }
    return result;
}
} // namespace lemo::catalyst
