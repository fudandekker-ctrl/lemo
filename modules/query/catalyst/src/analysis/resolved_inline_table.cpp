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
#include "lemo/catalyst/analysis/resolved_inline_table.hpp"
namespace lemo::catalyst {
namespace {
std::string inline_rows_text(const std::vector<Expression::Children> &rows, bool json) {
    std::string text = "[";
    for (const auto &row : rows) {
        if (text.size() > 1) text += ',';
        text += '[';
        for (size_t i = 0; i < row.size(); ++i) { if (i) text += ','; text += json ? row[i]->to_json() : row[i]->as_code(); }
        text += ']';
    }
    return text + ']';
}
}
std::string ResolvedInlineTable::code_arguments() const {
    std::string attributes = "[";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->as_code(); }
    return inline_rows_text(rows(), false) + ',' + attributes + ']';
}
ResolvedInlineTable::JsonFields ResolvedInlineTable::json_fields() const {
    std::string attributes = "[";
    for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    return {{"rows", inline_rows_text(rows(), true)}, {"output", attributes + ']'}};
}
ResolvedInlineTable::GCArgs ResolvedInlineTable::prepare(PlanningOwnerAccess &access, Rows rows, Attributes output) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    for (const auto &row : rows) for (const auto &e : row)
        if (!e) throw std::invalid_argument("null inline table expression");
    for (const auto &a : output) if (!a) throw std::invalid_argument("null inline table output");
    StoredRows stored_rows;
    stored_rows.reserve(rows.size());
    for (const auto &row : rows) {
        std::vector<cppgc::Member<const Expression>> stored_row;
        stored_row.reserve(row.size());
        for (const auto &e : row) stored_row.push_back(access.member(e));
        stored_rows.push_back(std::move(stored_row));
    }
    StoredOutput stored_output;
    stored_output.reserve(output.size());
    for (const auto &a : output) stored_output.push_back(access.member(a));
    return {std::move(origin), std::move(children), {std::move(stored_rows), std::move(stored_output)}};
}
ResolvedInlineTable::ResolvedInlineTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
ResolvedInlineTable::Rows ResolvedInlineTable::rows() const {
    auto access = CurrentAccess::get();
    Rows rows;
    rows.reserve(fields_.get<0>().size());
    for (const auto &stored_row : fields_.get<0>()) {
        Expression::Children row;
        row.reserve(stored_row.size());
        for (const auto &e : stored_row) row.push_back(access.local(e));
        rows.push_back(std::move(row));
    }
    return rows;
}
LogicalPlan::Attributes ResolvedInlineTable::output() const {
    auto access = CurrentAccess::get();
    Attributes output;
    output.reserve(fields_.get<1>().size());
    for (const auto &a : fields_.get<1>()) output.push_back(access.local(a));
    return output;
}
LogicalPlan::Expressions ResolvedInlineTable::expression_arguments() const {
    Expressions result;
    for (const auto &row : this->rows()) result.insert(result.end(), row.begin(), row.end());
    const auto attributes = output();
    result.insert(result.end(), attributes.begin(), attributes.end());
    return result;
}
LogicalPlan::Ptr ResolvedInlineTable::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("inline table expression arity");
    Rows rows; size_t index = 0;
    for (const auto &original : this->rows()) {
        Expression::Children row;
        for (size_t i = 0; i < original.size(); ++i) row.push_back(expressions[index++]);
        rows.push_back(std::move(row));
    }
    Attributes output;
    for (size_t i = 0; i < fields_.get<1>().size(); ++i) {
        auto access = CurrentAccess::get();
        auto attribute = access.cast<const Attribute>(expressions[index++]);
        if (!attribute) throw std::invalid_argument("inline table output requires Attribute");
        output.push_back(std::move(attribute));
    }
    auto access = CurrentAccess::get();
    return NodeFactory<ResolvedInlineTable>::make(access, std::move(rows), std::move(output));
}
LogicalPlan::Ptr ResolvedInlineTable::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("inline table is a leaf");
    auto access = CurrentAccess::get();
    return NodeFactory<ResolvedInlineTable>::make(access, this->rows(), this->output());
}
bool ResolvedInlineTable::same_parameters(const LogicalPlan &node) const {
    const auto &other = static_cast<const ResolvedInlineTable &>(node);
    const auto own_rows = rows(), other_rows = other.rows();
    const auto own_output = output(), other_output = other.output();
    if (own_rows.size() != other_rows.size() || own_output.size() != other_output.size()) return false;
    for (size_t r = 0; r < own_rows.size(); ++r) {
        if (own_rows[r].size() != other_rows[r].size()) return false;
        for (size_t c = 0; c < own_rows[r].size(); ++c)
            if (!own_rows[r][c]->fast_equals(*other_rows[r][c])) return false;
    }
    for (size_t i = 0; i < own_output.size(); ++i)
        if (!own_output[i]->fast_equals(*other_output[i])) return false;
    return true;
}
size_t ResolvedInlineTable::parameter_hash() const {
    const auto own_rows = rows();
    size_t hash = own_rows.size();
    for (const auto &row : own_rows) {
        hash ^= row.size() + (hash << 6) + (hash >> 2);
        for (const auto &e : row) hash ^= e->hash_code() + (hash << 6) + (hash >> 2);
    }
    for (const auto &a : this->output()) hash ^= a->hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
} // namespace lemo::catalyst
