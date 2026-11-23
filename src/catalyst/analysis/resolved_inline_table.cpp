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
#include "cspark/catalyst/analysis/resolved_inline_table.hpp"
namespace cspark::catalyst {
ResolvedInlineTable::ResolvedInlineTable(Rows rows, Attributes output)
    : rows_(std::move(rows)), output_(std::move(output)) {
    for (const auto &row : rows_) for (const auto &e : row) if (!e) throw std::invalid_argument("null inline table expression");
    for (const auto &a : output_) if (!a) throw std::invalid_argument("null inline table output");
}
LogicalPlan::Expressions ResolvedInlineTable::expression_arguments() const {
    Expressions result;
    for (const auto &row : rows_) result.insert(result.end(), row.begin(), row.end());
    result.insert(result.end(), output_.begin(), output_.end());
    return result;
}
LogicalPlan::Ptr ResolvedInlineTable::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != expression_arguments().size()) throw std::invalid_argument("inline table expression arity");
    Rows rows; size_t index = 0;
    for (const auto &original : rows_) {
        Expression::Children row;
        for (size_t i = 0; i < original.size(); ++i) row.push_back(expressions[index++]);
        rows.push_back(std::move(row));
    }
    Attributes output;
    for (size_t i = 0; i < output_.size(); ++i) {
        auto attribute = std::dynamic_pointer_cast<const Attribute>(expressions[index++]);
        if (!attribute) throw std::invalid_argument("inline table output requires Attribute");
        output.push_back(std::move(attribute));
    }
    return std::make_shared<ResolvedInlineTable>(std::move(rows), std::move(output));
}
LogicalPlan::Ptr ResolvedInlineTable::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("inline table is a leaf");
    return std::make_shared<ResolvedInlineTable>(rows_, output_);
}
bool ResolvedInlineTable::same_parameters(const LogicalPlan &node) const {
    const auto &other = static_cast<const ResolvedInlineTable &>(node);
    if (rows_.size() != other.rows_.size() || output_.size() != other.output_.size()) return false;
    for (size_t r = 0; r < rows_.size(); ++r) {
        if (rows_[r].size() != other.rows_[r].size()) return false;
        for (size_t c = 0; c < rows_[r].size(); ++c) if (!rows_[r][c]->fast_equals(*other.rows_[r][c])) return false;
    }
    for (size_t i = 0; i < output_.size(); ++i) if (!output_[i]->fast_equals(*other.output_[i])) return false;
    return true;
}
size_t ResolvedInlineTable::parameter_hash() const {
    size_t hash = rows_.size();
    for (const auto &row : rows_) {
        hash ^= row.size() + (hash << 6) + (hash >> 2);
        for (const auto &e : row) hash ^= e->hash_code() + (hash << 6) + (hash >> 2);
    }
    for (const auto &a : output_) hash ^= a->hash_code() + (hash << 6) + (hash >> 2);
    return hash;
}
} // namespace cspark::catalyst
