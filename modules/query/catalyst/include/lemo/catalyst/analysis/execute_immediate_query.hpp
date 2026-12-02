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
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include <variant>
namespace lemo::catalyst {
class ExecuteImmediateQuery final : public UnresolvedLeafNode {
public:
    using UnresolvedAttributePtr = execution::PlanningBorrow<const UnresolvedAttribute>;
    using Query = std::variant<std::string, UnresolvedAttributePtr>;
    using Targets = std::vector<UnresolvedAttributePtr>;
private:
    using Stored = std::vector<cppgc::Member<const Expression>>;
    using StoredTargets = std::vector<cppgc::Member<const UnresolvedAttribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<Stored, std::optional<std::string>, cppgc::Member<const UnresolvedAttribute>, StoredTargets> fields;
    };
    friend struct NodeFactory<ExecuteImmediateQuery>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expressions args, Query query, Targets target_variables) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        Stored stored;
        for (const auto &expr : args) {
            if (!expr) throw std::invalid_argument("null execute immediate argument");
            stored.push_back(access.member(expr));
        }
        std::optional<std::string> text;
        cppgc::Member<const UnresolvedAttribute> variable;
        if (const auto *value = std::get_if<std::string>(&query)) text = *value;
        else {
            const auto expression = std::get<UnresolvedAttributePtr>(query);
            if (!expression) throw std::invalid_argument("null execute immediate query variable");
            variable = access.member(expression);
        }
        StoredTargets targets;
        for (const auto &target : target_variables) {
            if (!target) throw std::invalid_argument("null execute immediate target variable");
            targets.push_back(access.member(target));
        }
        return {std::move(origin), std::move(children), {std::move(stored), std::move(text), variable, std::move(targets)}};
    }
public:
    ExecuteImmediateQuery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    auto args() const { return member_view(fields_.get<0>()); }
    Query query() const {
        if (fields_.get<1>()) return *fields_.get<1>();
        auto access = CurrentAccess::get();
        return access.local(fields_.get<2>());
    }
    auto target_variables() const { return member_view(fields_.get<3>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ExecuteImmediateQuery"; }
    std::string arg_string(int32_t) const override { return query_json(); }
    std::string code_arguments() const override { return args_json() + ',' + query_json() + ',' + targets_json(); }
    JsonFields json_fields() const override { return {{"args", args_json()}, {"query", query_json()}, {"targetVariables", targets_json()}}; }
protected:
    // Spark QueryPlan traverses Seq/Some, but not Either: query Right is hidden
    // from generic expression rewriting, while args and targets participate.
    Expressions expression_arguments() const override {
        const auto values = args();
        Expressions result(values.begin(), values.end());
        for (const auto &target : target_variables()) result.push_back(target);
        return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ExecuteImmediateQuery is a leaf");
        auto access = CurrentAccess::get();
        const auto values = args();
        const auto targets = target_variables();
        return NodeFactory<ExecuteImmediateQuery>::make(access, Expressions(values.begin(), values.end()), query(), Targets(targets.begin(), targets.end()));
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        const auto arg_count = args().size();
        if (expressions.size() != arg_count + target_variables().size()) throw std::invalid_argument("execute immediate expression arity");
        auto access = CurrentAccess::get();
        Targets targets;
        for (size_t i = arg_count; i < expressions.size(); ++i) {
            auto target = access.cast<const UnresolvedAttribute>(expressions[i]);
            if (!target) throw std::invalid_argument("execute immediate target must be UnresolvedAttribute");
            targets.push_back(target);
        }
        return NodeFactory<ExecuteImmediateQuery>::make(access, Expressions(expressions.begin(), expressions.begin() + arg_count), query(), std::move(targets));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const ExecuteImmediateQuery &>(plan);
        if (fields_.get<1>() != other.fields_.get<1>()) return false;
        if (!fields_.get<1>() && !fields_.get<2>()->fast_equals(*other.fields_.get<2>())) return false;
        const auto own_exprs = expression_arguments(), other_exprs = other.expression_arguments();
        if (own_exprs.size() != other_exprs.size() || args().size() != other.args().size()) return false;
        for (size_t i = 0; i < own_exprs.size(); ++i) if (!own_exprs[i]->fast_equals(*other_exprs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = fields_.get<1>().has_value();
        const auto add = [&](size_t value) { hash ^= value + (hash << 6) + (hash >> 2); };
        add(fields_.get<1>() ? std::hash<std::string>{}(*fields_.get<1>()) : fields_.get<2>()->hash_code());
        add(args().size());
        for (const auto &expr : expression_arguments()) add(expr->hash_code());
        return hash;
    }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::EXECUTE_IMMEDIATE}; }
private:
    std::string query_json() const {
        return fields_.get<1>() ? "{\"left\":" + quote_json(*fields_.get<1>()) + '}' : "{\"right\":" + fields_.get<2>()->to_json() + '}';
    }
    std::string args_json() const {
        std::string result = "[";
        for (const auto &expr : args()) { if (result.size() > 1) result += ','; result += expr->to_json(); }
        return result + ']';
    }
    std::string targets_json() const {
        std::string result = "[";
        for (const auto &target : target_variables()) { if (result.size() > 1) result += ','; result += target->to_json(); }
        return result + ']';
    }
    PlanningFields<Stored, std::optional<std::string>, cppgc::Member<const UnresolvedAttribute>, StoredTargets> fields_;
};
} // namespace lemo::catalyst
