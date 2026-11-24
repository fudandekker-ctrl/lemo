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
#include "cspark/catalyst/plans/query_plan.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"

namespace cspark::catalyst {
// Companion-object state from AnalysisHelper.scala. The harness supplies the
// process testing flag; the two independent nesting depths are thread-local.
class AnalysisHelperContext {
public:
    static bool testing();
    static int in_analyzer();
    static int resolve_operator_depth();
    class Scope {
    public:
        explicit Scope(bool analyzer);
        ~Scope();
        Scope(const Scope &) = delete;
        Scope &operator=(const Scope &) = delete;
    private:
        bool analyzer_;
    };
    class TestingScope {
    public:
        explicit TestingScope(bool testing);
        ~TestingScope();
        TestingScope(const TestingScope &) = delete;
        TestingScope &operator=(const TestingScope &) = delete;
    private:
        bool previous_;
    };
    template<class F> static decltype(auto) mark_in_analyzer(F &&action) {
        Scope scope(true); return std::forward<F>(action)();
    }
    template<class F> static decltype(auto) allow_invoking_transforms_in_analyzer(F &&action) {
        Scope scope(false); return std::forward<F>(action)();
    }
};
// Scala's self: LogicalPlan is expressed as a CRTP plan-family parameter. The
// permanent LogicalPlan composes this with its stats/constraints/key traits;
// this is not a replacement LP or an alternate analysis entry.
template<class PlanType> class AnalysisHelper : public QueryPlan<PlanType> {
public:
    using Base = QueryPlan<PlanType>;
    using Ptr = typename Base::Ptr;
    using Rule = typename Base::Rule;
    using OutputRule = typename Base::OutputRule;
    using Condition = typename Base::Condition;
    void Trace(cppgc::Visitor *visitor) const override {
        Base::Trace(visitor); analysis_fields_.Trace(visitor);
    }
    bool analyzed() const { return analysis_fields_.template get<0>(); }
    // Internal compiler API: only CheckAnalysis may mark accepted plans in the
    // production pipeline. Marking does not substitute for resolved/validation.
    void set_analyzed() const {
        if (!analyzed()) {
            analysis_fields_.template get<0>() = true;
            for (const auto &child : this->children()) child->set_analyzed();
        }
    }
    Ptr resolve_operators(const Rule &rule) const { return resolve_operators_with_pruning(this->always_process, unknown_rule_id, rule); }
    Ptr resolve_operators_with_pruning(const Condition &condition, RuleId id, const Rule &rule) const {
        return resolve_operators_down_with_pruning(condition, id, rule);
    }
    Ptr resolve_operators_up(const Rule &rule) const { return resolve_operators_up_with_pruning(this->always_process, unknown_rule_id, rule); }
    Ptr resolve_operators_down(const Rule &rule) const { return resolve_operators_down_with_pruning(this->always_process, unknown_rule_id, rule); }
    Ptr resolve_operators_up_with_pruning(const Condition &condition, RuleId id, const Rule &rule) const {
        if (analyzed() || !condition(this->tree_pattern_bits()) || this->is_rule_ineffective(id)) return this->self();
        return AnalysisHelperContext::allow_invoking_transforms_in_analyzer([&] {
            auto after_children = this->map_children([&](const Ptr &child) { return child->resolve_operators_up_with_pruning(condition, id, rule); });
            auto input = this->fast_equals(*after_children) ? this->self() : after_children;
            auto after = apply_rule(rule, input);
            if (&*after == this) this->mark_rule_as_ineffective(id);
            else after->copy_tags_from(*this);
            return after;
        });
    }
    Ptr resolve_operators_down_with_pruning(const Condition &condition, RuleId id, const Rule &rule) const {
        if (analyzed() || !condition(this->tree_pattern_bits()) || this->is_rule_ineffective(id)) return this->self();
        return AnalysisHelperContext::allow_invoking_transforms_in_analyzer([&] {
            auto after = apply_rule(rule, this->self());
            if (this->fast_equals(*after)) {
                auto rewritten = this->map_children([&](const Ptr &child) { return child->resolve_operators_down_with_pruning(condition, id, rule); });
                if (&*rewritten == this) this->mark_rule_as_ineffective(id);
                else rewritten->copy_tags_from(*this);
                return rewritten;
            }
            auto rewritten = after->map_children([&](const Ptr &child) { return child->resolve_operators_down_with_pruning(condition, id, rule); });
            rewritten->copy_tags_from(*this);
            return rewritten;
        });
    }
    Ptr resolve_operators_up_with_subqueries_and_pruning(const Condition &condition, RuleId id, const Rule &rule) const {
        return resolve_operators_up_with_pruning(condition, id, [&](const Ptr &plan) -> std::optional<Ptr> {
            auto transformed = plan->transform_expressions_up_with_pruning([&](const TreePatternBits &bits) {
                return bits.contains_pattern(TreePattern::PLAN_EXPRESSION) && condition(bits);
            }, unknown_rule_id, [&](const Expression::Ptr &e) -> std::optional<Expression::Ptr> {
                if (const auto *subquery = dynamic_cast<const SubqueryExpression<PlanType> *>(&*e))
                    return subquery->with_new_plan(subquery->plan()->resolve_operators_up_with_subqueries_and_pruning(condition, id, rule));
                return {};
            });
            return rule(transformed).value_or(transformed);
        });
    }
    Ptr resolve_operators_up_with_new_output(const OutputRule &rule) const {
        if (analyzed()) return this->self();
        return transform_up_with_new_output(rule, [](const Ptr &p) { return p->analyzed(); }, [](const Ptr &p) { return p->resolved(); });
    }
    Ptr transform_up_with_new_output(const OutputRule &rule,
            const std::function<bool(const Ptr &)> &skip = [](const Ptr &) { return false; },
            const std::function<bool(const Ptr &)> &can_get_output = [](const Ptr &) { return true; }) const override {
        return AnalysisHelperContext::allow_invoking_transforms_in_analyzer([&] { return Base::transform_up_with_new_output(rule, skip, can_get_output); });
    }
    Ptr resolve_expressions(const Expression::Rule &rule) const { return resolve_expressions_with_pruning(this->always_process, unknown_rule_id, rule); }
    Ptr resolve_expressions_down(const Expression::Rule &rule) const { return resolve_expressions_down_with_pruning(this->always_process, unknown_rule_id, rule); }
    Ptr resolve_expressions_up(const Expression::Rule &rule) const { return resolve_expressions_up_with_pruning(this->always_process, unknown_rule_id, rule); }
    Ptr resolve_expressions_with_pruning(const Condition &condition, RuleId id, const Expression::Rule &rule) const {
        return resolve_expressions_down_with_pruning(condition, id, rule);
    }
    Ptr resolve_expressions_down_with_pruning(const Condition &condition, RuleId id, const Expression::Rule &rule) const {
        return resolve_operators_with_pruning(condition, id, [&](const Ptr &plan) -> std::optional<Ptr> {
            return plan->transform_expressions_with_pruning(condition, id, rule);
        });
    }
    Ptr resolve_expressions_up_with_pruning(const Condition &condition, RuleId id, const Expression::Rule &rule) const {
        return resolve_operators_up_with_pruning(condition, id, [&](const Ptr &plan) -> std::optional<Ptr> {
            return plan->transform_expressions_up_with_pruning(condition, id, rule);
        });
    }
    Ptr transform_down_with_pruning(const Condition &condition, RuleId id, const Rule &rule) const override {
        assert_not_analysis_rule(); return Base::transform_down_with_pruning(condition, id, rule);
    }
    Ptr transform_up_with_pruning(const Condition &condition, RuleId id, const Rule &rule) const override {
        assert_not_analysis_rule(); return Base::transform_up_with_pruning(condition, id, rule);
    }
    Ptr transform_all_expressions_with_pruning(const Condition &condition, RuleId id, const Expression::Rule &rule) const override {
        assert_not_analysis_rule(); return Base::transform_all_expressions_with_pruning(condition, id, rule);
    }
    Ptr clone() const override {
        auto cloned = Base::clone();
        if (analyzed()) cloned->set_analyzed();
        return cloned;
    }
protected:
    using PreparedOrigin = typename Base::PreparedOrigin;
    AnalysisHelper(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
        : Base(access, std::move(origin)), analysis_fields_(std::tuple<bool>{false}) {}
    void assert_not_analysis_rule() const {
        if (AnalysisHelperContext::testing() && AnalysisHelperContext::in_analyzer() > 0 && AnalysisHelperContext::resolve_operator_depth() == 0)
            throw std::logic_error("transform method called in Analyzer; use resolve operators/expressions");
    }
    Ptr update_outer_references_in_subquery(const Ptr &plan, const AttributeMap<AttributePtr> &mapping) const override {
        return AnalysisHelperContext::allow_invoking_transforms_in_analyzer([&] { return Base::update_outer_references_in_subquery(plan, mapping); });
    }
private:
    Ptr apply_rule(const Rule &rule, const Ptr &input) const {
        auto result = CurrentOrigin::with_origin(this->origin(), [&] { return rule(input).value_or(input); });
        if (!result) throw std::invalid_argument("null analysis rule result");
        return result;
    }
    mutable PlanningFields<bool> analysis_fields_;
};
} // namespace cspark::catalyst
