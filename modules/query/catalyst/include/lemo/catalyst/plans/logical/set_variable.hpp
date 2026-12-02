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
#include "lemo/catalyst/plans/logical/command.hpp"
namespace lemo::catalyst {
class SetVariable final : public UnaryCommand {
private:
    using StoredTargets = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Command>::PreparedChildren children; std::tuple<StoredTargets> fields; };
    friend struct NodeFactory<SetVariable>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expressions target_variables, Ptr source_query) {
        Children raw_children{std::move(source_query)};
        auto origin = capture_origin();
        auto children = UnaryLike<Command>::prepare_children(access, std::move(raw_children));
        StoredTargets stored;
        for (const auto &target : target_variables) {
            if (!target) throw std::invalid_argument("null target variable expression");
            stored.push_back(access.member(target));
        }
        return {std::move(origin), std::move(children), {std::move(stored)}};
    }
public:
    SetVariable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Expressions target_variables() const {
        auto access = CurrentAccess::get();
        Expressions result;
        for (const auto &target : fields_.get<0>()) result.push_back(access.local(target));
        return result;
    }
    Ptr source_query() const { return child(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryCommand::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SetVariable"; }
    std::string arg_string(int32_t) const override { return targets_json(); }
    std::string code_arguments() const override { return targets_json() + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"targetVariables", targets_json()}, {"sourceQuery", child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return target_variables(); }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<SetVariable>::make(access, target_variables(), children.at(0));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<SetVariable>::make(access, std::move(expressions), child());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const SetVariable &>(plan);
        const auto own = target_variables(), theirs = other.target_variables();
        if (own.size() != theirs.size()) return false;
        for (size_t i = 0; i < own.size(); ++i) if (!own[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = fields_.get<0>().size();
        for (const auto &target : target_variables()) hash ^= target->hash_code() + (hash << 6) + (hash >> 2);
        return hash;
    }
private:
    std::string targets_json() const {
        std::string result = "[";
        for (const auto &target : target_variables()) { if (result.size() > 1) result += ','; result += target->to_json(); }
        return result + ']';
    }
    PlanningFields<StoredTargets> fields_;
};
} // namespace lemo::catalyst
