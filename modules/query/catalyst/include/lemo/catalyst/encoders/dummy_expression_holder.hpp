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
// ExpressionEncoder.scala:356. A description for optimizer expression rewriting;
// it never supplies an object encoder or native physical execution.
class DummyExpressionHolder final : public LeafNode {
private:
    using Stored = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; std::tuple<Stored> fields; };
    friend struct NodeFactory<DummyExpressionHolder>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expressions exprs) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        Stored stored;
        for (const auto &expr : exprs) {
            if (!expr) throw std::invalid_argument("null holder expression");
            stored.push_back(access.member(expr));
        }
        return {std::move(origin), std::move(children), {std::move(stored)}};
    }
public:
    DummyExpressionHolder(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    auto exprs() const { return member_view(fields_.get<0>()); }
    bool resolved() const override { return true; }
    Attributes output() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "DummyExpressionHolder"; }
    std::string arg_string(int32_t max_fields) const override {
        std::string result;
        const auto values = exprs();
        for (size_t i = 0; i < values.size() && i < diagnostic_field_count(max_fields); ++i) {
            if (i) result += ',';
            result += values[i]->simple_string(max_fields);
        }
        if (values.size() > diagnostic_field_count(max_fields)) result += "...";
        return result;
    }
    std::string code_arguments() const override { return expressions_json(); }
    JsonFields json_fields() const override { return {{"exprs", expressions_json()}}; }
protected:
    Expressions expression_arguments() const override { const auto values = exprs(); return {values.begin(), values.end()}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DummyExpressionHolder is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<DummyExpressionHolder>::make(access, expression_arguments());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != exprs().size()) throw std::invalid_argument("holder expression arity");
        auto access = CurrentAccess::get();
        return NodeFactory<DummyExpressionHolder>::make(access, std::move(expressions));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto own = exprs(), other = static_cast<const DummyExpressionHolder &>(plan).exprs();
        if (own.size() != other.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*other[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &expr : exprs()) hash ^= expr->hash_code() + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    std::string expressions_json() const {
        std::string result = "[";
        for (const auto &expr : exprs()) { if (result.size() > 1) result += ','; result += expr->to_json(); }
        return result + ']';
    }
    PlanningFields<Stored> fields_;
};
} // namespace lemo::catalyst
