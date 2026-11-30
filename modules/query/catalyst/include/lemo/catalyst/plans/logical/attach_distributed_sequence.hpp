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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::catalyst {
// Source pythonLogicalOperators.scala:346–361. This permanent metadata node
// does not install the internal function, Python API or sequence execution.
class AttachDistributedSequence final : public UnaryNode {
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const Attribute>> fields;
    };
    friend struct NodeFactory<AttachDistributedSequence>;
    static GCArgs prepare(PlanningOwnerAccess &access, AttributePtr sequence, Ptr child) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
        if (!sequence) throw std::invalid_argument("null sequence attribute");
        return {std::move(origin), std::move(children), {access.member(sequence)}};
    }
public:
    AttachDistributedSequence(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    AttributePtr sequence_attr() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    AttributeSet produced_attributes() const override { return AttributeSet(sequence_attr()); }
    Attributes output() const override { auto result = child()->output(); result.insert(result.begin(), sequence_attr()); return result; }
    std::string node_name() const override { return "AttachDistributedSequence"; }
    std::string arg_string(int32_t max_fields) const override {
        const auto attrs = output(); std::string result = "[";
        for (size_t i = 0; i < attrs.size() && i < lemo::catalyst::diagnostic_field_count(max_fields); ++i) { if (i) result += ", "; result += attrs[i]->simple_string(max_fields); }
        if (attrs.size() > lemo::catalyst::diagnostic_field_count(max_fields)) { if (max_fields > 0) result += ", "; result += "... " + std::to_string(attrs.size() - lemo::catalyst::diagnostic_field_count(max_fields)) + " more fields"; }
        return result + "] Index: " + sequence_attr()->simple_string(max_fields);
    }
    std::string simple_string(int32_t max_fields = 25) const override { return node_name() + arg_string(max_fields); }
    std::string code_arguments() const override { return sequence_attr()->as_code() + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"sequenceAttr", sequence_attr()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {sequence_attr()}; }
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get(); return NodeFactory<AttachDistributedSequence>::make(access, sequence_attr(), children.at(0)); }
    Ptr copy_with_expressions(Expressions e) const override {
        if (e.size() != 1) throw std::invalid_argument("sequence expression arity");
        auto access = CurrentAccess::get();
        auto attr = access.cast<const Attribute>(e[0]); if (!attr) throw std::invalid_argument("sequence requires Attribute");
        return NodeFactory<AttachDistributedSequence>::make(access, std::move(attr), child());
    }
    bool same_parameters(const LogicalPlan &p) const override { return sequence_attr()->fast_equals(*static_cast<const AttachDistributedSequence &>(p).sequence_attr()); }
    size_t parameter_hash() const override { return sequence_attr()->hash_code(); }
private: PlanningFields<cppgc::Member<const Attribute>> fields_;
};
} // namespace lemo::catalyst
