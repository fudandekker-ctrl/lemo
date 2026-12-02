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
#include "lemo/catalyst/analysis/unresolved_inline_table.hpp"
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
std::string UnresolvedInlineTable::code_arguments() const {
    std::string names_text = "[";
    for (const auto &name : names()) { if (names_text.size() > 1) names_text += ','; names_text += quote_json(name); }
    return names_text + "]," + inline_rows_text(rows(), false);
}
UnresolvedInlineTable::JsonFields UnresolvedInlineTable::json_fields() const {
    std::string names_text = "[";
    for (const auto &name : names()) { if (names_text.size() > 1) names_text += ','; names_text += quote_json(name); }
    return {{"names", names_text + ']'}, {"rows", inline_rows_text(rows(), true)}};
}
UnresolvedInlineTable::GCArgs UnresolvedInlineTable::prepare(PlanningOwnerAccess &access, std::vector<std::string> names, Rows rows) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    for (const auto &row : rows) for (const auto &e : row)
        if (!e) throw std::invalid_argument("null inline table expression");
    StoredRows stored_rows;
    stored_rows.reserve(rows.size());
    for (const auto &row : rows) {
        std::vector<cppgc::Member<const Expression>> stored_row;
        stored_row.reserve(row.size());
        for (const auto &e : row) stored_row.push_back(access.member(e));
        stored_rows.push_back(std::move(stored_row));
    }
    return {std::move(origin), std::move(children), {std::move(names), std::move(stored_rows)}};
}
UnresolvedInlineTable::UnresolvedInlineTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
UnresolvedInlineTable::Rows UnresolvedInlineTable::rows() const {
    auto access = CurrentAccess::get();
    Rows rows;
    rows.reserve(fields_.get<1>().size());
    for (const auto &stored_row : fields_.get<1>()) {
        Expression::Children row;
        row.reserve(stored_row.size());
        for (const auto &e : stored_row) row.push_back(access.local(e));
        rows.push_back(std::move(row));
    }
    return rows;
}
bool UnresolvedInlineTable::expressions_resolved() const {
    for (const auto &row : this->rows()) for (const auto &e : row) if (!e->resolved()) return false;
    return true;
}
LogicalPlan::Expressions UnresolvedInlineTable::expression_arguments() const {
    Expressions result;
    for (const auto &row : this->rows()) result.insert(result.end(), row.begin(), row.end());
    return result;
}
LogicalPlan::Ptr UnresolvedInlineTable::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("inline expression arity");
    Rows rows; size_t offset = 0;
    for (const auto &row : this->rows()) {
        rows.emplace_back(expressions.begin()+offset, expressions.begin()+offset+row.size()); offset += row.size();
    }
    auto access = CurrentAccess::get();
    return NodeFactory<UnresolvedInlineTable>::make(access, this->names(), std::move(rows));
}
LogicalPlan::Ptr UnresolvedInlineTable::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("inline table is a leaf");
    auto access = CurrentAccess::get();
    return NodeFactory<UnresolvedInlineTable>::make(access, this->names(), this->rows());
}
bool UnresolvedInlineTable::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const UnresolvedInlineTable &>(p);
    const auto own_rows = rows(), other_rows = other.rows();
    if (names() != other.names() || own_rows.size() != other_rows.size()) return false;
    for (size_t r = 0; r < own_rows.size(); ++r) {
        if (own_rows[r].size() != other_rows[r].size()) return false;
        for (size_t c = 0; c < own_rows[r].size(); ++c)
            if (!own_rows[r][c]->fast_equals(*other_rows[r][c])) return false;
    }
    return true;
}
size_t UnresolvedInlineTable::parameter_hash() const {
    const auto own_rows = rows();
    size_t h=own_rows.size();
    for (const auto &n:this->names()) h ^= std::hash<std::string>{}(n)+(h<<6)+(h>>2);
    for (const auto &row:own_rows) { h ^= row.size()+(h<<6)+(h>>2); for (const auto &e:row) h ^= e->hash_code()+(h<<6)+(h>>2); }
    return h;
}
} // namespace lemo::catalyst
