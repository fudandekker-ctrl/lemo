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
#include "cspark/catalyst/plans/logical/planning_native_hints.hpp"
namespace cspark::catalyst {
class UnresolvedHint final : public UnaryNode {
private:
    using StoredParameters = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<std::string, StoredParameters> fields;
    };
    friend struct NodeFactory<UnresolvedHint>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, Expressions, Ptr);
public:
    UnresolvedHint(PlanningOwnerAccess &, GCArgs &&) noexcept;
    const std::string &name() const { return fields_.get<0>(); }
    Expressions parameters() const;
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    bool resolved() const override { return child()->resolved(); }
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "UnresolvedHint"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return parameters(); }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedHint>::make(access, name(), std::move(expressions), child());
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedHint>::make(access, name(), parameters(), children.at(0));
    }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_HINT}; }
private:
    PlanningFields<std::string, StoredParameters> fields_;
};
class ResolvedHint final : public UnaryNode {
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<QualifiedNative<HintInfo>> fields;
    };
    friend struct NodeFactory<ResolvedHint>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, HintInfo hints = {}) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
        return {std::move(origin), std::move(children), {qualify_native(std::move(hints))}};
    }
public:
    ResolvedHint(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const HintInfo &hints() const { return fields_.get<0>().get(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "ResolvedHint"; }
    std::string arg_string(size_t) const override { return hints().to_string(); }
    std::string code_arguments() const override { return child()->as_code()+','+hints().to_string(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},{"hints",quote_json(hints().to_string())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ResolvedHint has no expressions");
        auto access = CurrentAccess::get();
        return NodeFactory<ResolvedHint>::make(access, child(), hints());
    }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<ResolvedHint>::make(access, children.at(0), hints());
    }
    bool same_parameters(const LogicalPlan &p) const override { return hints()==static_cast<const ResolvedHint &>(p).hints(); }
    size_t parameter_hash() const override { return hints().strategy ? std::hash<std::string>{}(hints().strategy->display_name())+1 : 0; }
    Ptr do_canonicalize() const override { return child()->canonicalized(); }
private:
    PlanningFields<QualifiedNative<HintInfo>> fields_;
};
} // namespace cspark::catalyst
