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
#pragma once
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include "cspark/catalyst/expressions/non_sql_expression.hpp"
namespace cspark::catalyst {
class UnresolvedOrdinal final : public NonSQLExpression<UnevaluableExpression<LeafExpression>> {
public:
    explicit UnresolvedOrdinal(int32_t ordinal) : ordinal_(ordinal) {}
    int32_t ordinal() const { return ordinal_; }
    bool resolved() const override { return false; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved ordinal: dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved ordinal: nullable"); }
    std::string node_name() const override { return "UnresolvedOrdinal"; }
    std::string arg_string(size_t) const override { return std::to_string(ordinal_); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"ordinal", std::to_string(ordinal_)}}; }
protected:
    Ptr copy_with_children(Children c) const override {
        if (!c.empty()) throw std::invalid_argument("UnresolvedOrdinal is a leaf");
        return std::make_shared<UnresolvedOrdinal>(ordinal_);
    }
    bool same_parameters(const Expression &e) const override { return ordinal_ == static_cast<const UnresolvedOrdinal &>(e).ordinal_; }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(ordinal_); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_ORDINAL}; }
private:
    const int32_t ordinal_;
};
} // namespace cspark::catalyst
