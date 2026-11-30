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
#include "lemo/catalyst/expressions/unevaluable.hpp"
namespace lemo::catalyst {
// This source leaf is not Star/NamedExpression. ColumnResolutionHelper first
// resolves it by plan identity into the existing ResolvedStar descriptor.
class UnresolvedDataFrameStar final : public UnevaluableExpression<LeafExpression> {
    using Fields = PlanningFields<int64_t>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<UnresolvedDataFrameStar>;
    static GCArgs prepare(PlanningOwnerAccess &access, int64_t id) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, {});
        return {std::move(origin), std::move(children), Fields({id})};
    }
public:
    UnresolvedDataFrameStar(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    int64_t plan_id() const { return fields_.get<0>(); }
    bool resolved() const override { return false; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved UnresolvedDataFrameStar.dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved UnresolvedDataFrameStar.nullable"); }
    std::string node_name() const override { return "UnresolvedDataFrameStar"; }
    std::string simple_string(int32_t = 25) const override { return node_name(); }
    std::string arg_string(int32_t) const override { return std::to_string(plan_id()); }
    std::string code_arguments() const override { return std::to_string(plan_id()); }
    JsonFields json_fields() const override { return {{"planId", std::to_string(plan_id())}}; }
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression::Trace(v); fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnresolvedDataFrameStar is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedDataFrameStar>::make(access, plan_id());
    }
    bool same_parameters(const Expression &e) const override { return plan_id() == static_cast<const UnresolvedDataFrameStar &>(e).plan_id(); }
    size_t parameter_hash() const override { return std::hash<int64_t>{}(plan_id()); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_DF_STAR}; }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
