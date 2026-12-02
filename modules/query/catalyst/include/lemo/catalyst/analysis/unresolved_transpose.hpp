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
#include "lemo/catalyst/analysis/unresolved_plan.hpp"

namespace lemo::catalyst {
// unresolved.scala:1148-1156. The analyzer must resolve/replace this descriptor.
class UnresolvedTranspose final : public UnresolvedUnaryNode {
private:
    using Stored = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<Stored> fields;
    };
    friend struct NodeFactory<UnresolvedTranspose>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expressions indices, Ptr child) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        auto children = UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children));
        Stored stored;
        for (const auto &expression : indices) {
            if (!expression) throw std::invalid_argument("null UnresolvedTranspose expression");
            stored.push_back(access.member(expression));
        }
        return {std::move(origin), std::move(children), {std::move(stored)}};
    }
public:
    UnresolvedTranspose(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedUnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    auto indices() const { return member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedUnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return {}; }
    bool resolved() const override { return false; }
    std::string node_name() const override { return "UnresolvedTranspose"; }
    std::string arg_string(int32_t max_fields) const override {
        std::string result;
        const auto values = indices();
        for (size_t i = 0; i < values.size() && i < diagnostic_field_count(max_fields); ++i) {
            if (i) result += ',';
            result += values[i]->simple_string(max_fields);
        }
        if (values.size() > diagnostic_field_count(max_fields)) result += "...";
        return result;
    }
    std::string code_arguments() const override {
        std::string text = "[";
        for (const auto &index : indices()) { if (text.size() > 1) text += ','; text += index->as_code(); }
        return text + "]," + child()->as_code();
    }
    JsonFields json_fields() const override {
        std::string result = "[";
        const auto values = indices();
        for (size_t i = 0; i < values.size(); ++i) {
            if (i) result += ',';
            result += values[i]->to_json();
        }
        return {{"indices", result + ']'}, {"child", child()->to_json()}};
    }
protected:
    Expressions expression_arguments() const override { const auto values = indices(); return {values.begin(), values.end()}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedTranspose>::make(access, expression_arguments(), children.at(0));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != fields_.get<0>().size()) throw std::invalid_argument("UnresolvedTranspose expression arity");
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedTranspose>::make(access, std::move(expressions), child());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const UnresolvedTranspose &>(plan);
        const auto left = indices(), right = other.indices();
        if (left.size() != right.size()) return false;
        for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = 0;
        for (const auto &expression : indices()) hash ^= expression->hash_code() + (hash << 6) + (hash >> 2);
        return hash;
    }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_TRANSPOSE}; }
private:
    PlanningFields<Stored> fields_;
};
} // namespace lemo::catalyst
