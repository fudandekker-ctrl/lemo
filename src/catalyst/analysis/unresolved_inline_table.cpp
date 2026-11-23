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
#include "cspark/catalyst/analysis/unresolved_inline_table.hpp"
namespace cspark::catalyst {
UnresolvedInlineTable::UnresolvedInlineTable(std::vector<std::string> names, Rows rows)
    : names_(std::move(names)), rows_(std::move(rows)) {
    for (const auto &row : rows_) for (const auto &e : row) if (!e) throw std::invalid_argument("null inline table expression");
}
bool UnresolvedInlineTable::expressions_resolved() const {
    for (const auto &row : rows_) for (const auto &e : row) if (!e->resolved()) return false;
    return true;
}
LogicalPlan::Expressions UnresolvedInlineTable::expression_arguments() const {
    Expressions result;
    for (const auto &row : rows_) result.insert(result.end(), row.begin(), row.end());
    return result;
}
LogicalPlan::Ptr UnresolvedInlineTable::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("inline expression arity");
    Rows rows; size_t offset = 0;
    for (const auto &row : rows_) {
        rows.emplace_back(expressions.begin()+offset, expressions.begin()+offset+row.size()); offset += row.size();
    }
    return std::make_shared<UnresolvedInlineTable>(names_, std::move(rows));
}
LogicalPlan::Ptr UnresolvedInlineTable::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("inline table is a leaf");
    return std::make_shared<UnresolvedInlineTable>(names_, rows_);
}
bool UnresolvedInlineTable::same_parameters(const LogicalPlan &p) const {
    const auto &other = static_cast<const UnresolvedInlineTable &>(p);
    if (names_ != other.names_ || rows_.size() != other.rows_.size()) return false;
    for (size_t r=0;r<rows_.size();++r) {
        if (rows_[r].size()!=other.rows_[r].size()) return false;
        for (size_t c=0;c<rows_[r].size();++c) if (!rows_[r][c]->fast_equals(*other.rows_[r][c])) return false;
    }
    return true;
}
size_t UnresolvedInlineTable::parameter_hash() const {
    size_t h=rows_.size();
    for (const auto &n:names_) h ^= std::hash<std::string>{}(n)+(h<<6)+(h>>2);
    for (const auto &row:rows_) { h ^= row.size()+(h<<6)+(h>>2); for (const auto &e:row) h ^= e->hash_code()+(h<<6)+(h>>2); }
    return h;
}
} // namespace cspark::catalyst
