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
// MultiResult.scala:22-31. Only the final child's output is public; prior
// children remain ordinary plan children, never concatenated result schemas.
class MultiResult final : public LogicalPlan {
private:
    using Stored = std::vector<cppgc::Member<const LogicalPlan>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<Stored> fields; };
    friend struct NodeFactory<MultiResult>;
    static GCArgs prepare(PlanningOwnerAccess &access, Children children) {
        auto origin = capture_origin();
        Stored stored;
        for (const auto &child : children) {
            if (!child) throw std::invalid_argument("null MultiResult child");
            stored.push_back(access.member(child));
        }
        return {std::move(origin), {std::move(stored)}};
    }
public:
    MultiResult(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LogicalPlan(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const LogicalPlan> children() const final { return member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { LogicalPlan::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return children().empty() ? Attributes{} : children().back()->output(); }
    std::string node_name() const override { return "MultiResult"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override {
        std::string result = "[";
        for (const auto &child : children()) {
            if (result.size() > 1) result += ',';
            result += child->as_code();
        }
        return result + ']';
    }
    JsonFields json_fields() const override {
        std::string result = "[";
        for (const auto &child : children()) {
            if (result.size() > 1) result += ',';
            result += child->to_json();
        }
        return {{"children", result + ']'}};
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<MultiResult>::make(access, std::move(children));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("MultiResult has no expression fields");
        auto access = CurrentAccess::get();
        return NodeFactory<MultiResult>::make(access, children().to_vector());
    }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:
    PlanningFields<Stored> fields_;
};
} // namespace lemo::catalyst
