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
#include "cspark/catalyst/expressions/conditional_expression.hpp"

namespace cspark::catalyst {
class Coalesce final : public ComplexTypeMergingExpression<ConditionalExpression> {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs {
        PreparedOrigin origin;
        Fields fields;
        GCArgs(PreparedOrigin &&origin, Fields &&fields) noexcept
            : origin(std::move(origin)), fields(std::move(fields)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<Coalesce>;
    static Prepared prepare(execution::PlanningOwnerAccess &access, Children pins) {
        auto origin = capture_origin();
        std::vector<cppgc::Member<const Expression>> children;
        children.reserve(pins.size());
        for (const auto &child : pins) {
            if (!child) throw std::invalid_argument("null Coalesce child");
            children.push_back(access.member(child));
        }
        return {{std::move(origin), Fields(std::make_tuple(std::move(children)))}, std::move(pins)};
    }
public:
    Coalesce(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : ComplexTypeMergingExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *v) const override { ComplexTypeMergingExpression::Trace(v); fields_.Trace(v); }
    bool nullable() const override {
        return std::all_of(children().begin(), children().end(), [](const auto &child) { return child->nullable(); });
    }
    TypeCheckResult check_input_data_types() const override;
    Children always_evaluated_inputs() const override { return {Children(children().begin(), children().end()).at(0)}; }
    Ptr with_new_always_evaluated_inputs(Children inputs) const override {
        auto access = execution::CurrentAccess::get();
        if (children().size() > 1) inputs.insert(inputs.end(), std::next(children().begin()), children().end());
        return NodeFactory<Coalesce>::make(access, std::move(inputs));
    }
    std::vector<Children> branch_groups() const override { return children().size() > 1 ? std::vector<Children>{Children(children().begin(), children().end())} : std::vector<Children>{}; }
    std::string node_name() const override { return "Coalesce"; }
    std::string arg_string(size_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<Coalesce>::make(access, std::move(children)); }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::COALESCE}; }
private:
    const Fields fields_;
};
} // namespace cspark::catalyst
