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
private:
    using Fields = PlanningFields<int32_t>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnresolvedOrdinal>;
    static Prepared prepare(PlanningOwnerAccess &access, int32_t ordinal) { auto origin = capture_origin(); auto children = LeafLike<Expression>::prepare_children(access, Children{}); return {{std::move(origin), std::move(children), Fields(std::make_tuple(ordinal))}}; }
public:
    UnresolvedOrdinal(PlanningOwnerAccess &access, GCArgs &&args) noexcept : NonSQLExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { NonSQLExpression::Trace(v); fields_.Trace(v); }
    int32_t ordinal() const { return fields_.get<0>(); }
    bool resolved() const override { return false; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved ordinal: dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved ordinal: nullable"); }
    std::string node_name() const override { return "UnresolvedOrdinal"; }
    std::string arg_string(size_t) const override { return std::to_string(ordinal()); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"ordinal", std::to_string(ordinal())}}; }
protected:
    Ptr copy_with_children(Children c) const override {
        auto access = execution::CurrentAccess::get();
        if (!c.empty()) throw std::invalid_argument("UnresolvedOrdinal is a leaf");
        return NodeFactory<UnresolvedOrdinal>::make(access, ordinal());
    }
    bool same_parameters(const Expression &e) const override { return ordinal() == static_cast<const UnresolvedOrdinal &>(e).ordinal(); }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(ordinal()); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_ORDINAL}; }
private:
    const Fields fields_;
};
} // namespace cspark::catalyst
