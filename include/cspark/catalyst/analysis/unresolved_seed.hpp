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
namespace cspark::catalyst {
class UnresolvedSeed final : public UnevaluableExpression<LeafExpression> {
    using Shape = UnevaluableExpression<LeafExpression>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<UnresolvedSeed>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin(); auto children = LeafLike<Expression>::prepare_children(access, Children{});
        return {std::move(origin), std::move(children)};
    }
public:
    UnresolvedSeed(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    static PlanningBorrow<const UnresolvedSeed> instance();
    bool resolved() const override { return false; }
    bool nullable() const override { throw std::logic_error("UnresolvedSeed nullable unavailable"); }
    duckdb::LogicalType data_type() const override { throw std::logic_error("UnresolvedSeed dataType unavailable"); }
    std::string node_name() const override { return "UnresolvedSeed"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
} // namespace cspark::catalyst
