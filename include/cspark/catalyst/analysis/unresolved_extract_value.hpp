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
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"

namespace cspark::catalyst {
class UnresolvedExtractValue final : public UnevaluableExpression<BinaryExpression> {
public:
private:
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnresolvedExtractValue>;
    static Prepared prepare(PlanningOwnerAccess &access, Ptr child, Ptr extraction) { auto origin = capture_origin(); auto children = BinaryLike<Expression>::prepare_children(access, Children{std::move(child), std::move(extraction)}); return {{std::move(origin), std::move(children)}}; }
public:
    UnresolvedExtractValue(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)) {}
    Ptr child() const { return left(); }
    Ptr extraction() const { return right(); }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved extract value: dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved extract value: nullable"); }
    bool resolved() const override { return false; }
    std::string node_name() const override { return "UnresolvedExtractValue"; }
    std::string sql() const override { return child()->sql() + '[' + extraction()->sql() + ']'; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields) + '[' + extraction()->simple_string(fields) + ']'; }
    std::string code_arguments() const override { return child()->as_code() + ',' + extraction()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get();
        return NodeFactory<UnresolvedExtractValue>::make(access, children.at(0), children.at(1));
    }
};
} // namespace cspark::catalyst
