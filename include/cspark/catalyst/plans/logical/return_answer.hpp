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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
class ReturnAnswer final : public UnaryNode {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; };
    friend struct NodeFactory<ReturnAnswer>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        return {std::move(origin), UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children))};
    }
public:
    ReturnAnswer(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)) {}
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override { return child()->max_rows(); }
    std::string node_name() const override { return "ReturnAnswer"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child", child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get(); return NodeFactory<ReturnAnswer>::make(access, children.at(0)); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ReturnAnswer has no expression fields");
        auto access = CurrentAccess::get();
        return NodeFactory<ReturnAnswer>::make(access, child());
    }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
} // namespace cspark::catalyst
