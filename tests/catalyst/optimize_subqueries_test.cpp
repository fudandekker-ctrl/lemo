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
#include "planner_conf_fixture.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
#include "cspark/catalyst/plans/logical/subquery.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class ProbeOptimizer final : public Optimizer {
public:
    explicit ProbeOptimizer(OptimizerSettings settings = {}) : Optimizer(nullptr, std::move(settings)) {}
    Ptr execute(const Ptr &plan) const override {
        if (const auto sub = std::dynamic_pointer_cast<const Subquery>(plan)) {
            recursive_inputs.push_back(sub);
            if (recursive_action) return recursive_action(sub);
        }
        return Optimizer::execute(plan);
    }
    std::vector<Batch> default_batches() const override {
        return {{"Subquery", fixed_point(1), {std::make_shared<OptimizeSubqueries>(*this)}},
            {"Boolean", once, {std::make_shared<BooleanSimplification>()}}};
    }
    mutable std::vector<std::shared_ptr<const Subquery>> recursive_inputs;
    std::function<Ptr(const std::shared_ptr<const Subquery> &)> recursive_action;
};
auto attr() { return std::make_shared<AttributeReference>("a", duckdb::LogicalType::INTEGER); }
auto source(const AttributePtr &a) { return std::make_shared<LocalRelation>(LogicalPlan::Attributes{a}); }
auto sorted(const Plan &p) { return std::make_shared<Sort>(SortOrder::Ordering{}, true, p); }
auto project_expr(const Expression::Ptr &e) { return std::make_shared<Project>(Project::ProjectList{std::make_shared<Alias>(e, "s")}, std::make_shared<OneRowRelation>()); }
auto scalar_of(const Plan &p) {
    auto project = std::dynamic_pointer_cast<const Project>(p);
    check(bool(project), "host Project retained");
    auto alias = std::dynamic_pointer_cast<const Alias>(project->project_list()[0]);
    auto scalar = std::dynamic_pointer_cast<const ScalarSubquery>(alias->child());
    check(bool(scalar), "host ScalarSubquery retained"); return scalar;
}
template<class F> void internal(F action, const std::string &text) {
    try { action(); } catch (const CatalystInternalError &e) { check(std::string(e.what()).find(text) != std::string::npos, "internal invariant diagnostic"); return; }
    throw std::runtime_error("optimizer invariant accepted");
}
void ordinary_and_nested() {
    const auto a = attr(); const auto input = source(a);
    ProbeOptimizer optimizer;
    const auto id = ExprId::new_expr_id();
    auto sub = std::make_shared<ScalarSubquery>(sorted(input), Expression::Children{}, id,
        Expression::Children{Literal::true_literal()}, std::shared_ptr<const HintInfo>{}, false, true);
    auto result = scalar_of(optimizer.execute(project_expr(sub)));
    check(result->plan() == input && result->expr_id() == id && result->join_cond() == sub->join_cond() &&
        result->may_have_count_bug() == false && result->need_single_join() == true, "ordinary recursion drops only top Sort and retains source subquery fields");
    check(optimizer.recursive_inputs.size() == 1, "same Optimizer virtual execute receives Subquery boundary");
    auto projection = std::make_shared<Project>(Project::ProjectList{a}, sorted(input));
    auto through_project = scalar_of(optimizer.execute(project_expr(std::make_shared<ScalarSubquery>(projection))));
    check(std::dynamic_pointer_cast<const Project>(through_project->plan())->child() == input, "remove Sort through top Project chain");
    auto limit = std::make_shared<GlobalLimit>(std::make_shared<Literal>(duckdb::Value::INTEGER(1)), sorted(input));
    auto preserved = scalar_of(optimizer.execute(project_expr(std::make_shared<ScalarSubquery>(limit))));
    check(preserved->plan() == limit && std::dynamic_pointer_cast<const Sort>(limit->child()), "Sort below LIMIT remains semantically significant");
    const auto before = optimizer.recursive_inputs.size();
    check(Optimizer::OptimizeSubqueries(optimizer).apply(sorted(input))->fast_equals(*sorted(input)) && optimizer.recursive_inputs.size() == before,
        "ordinary query Sort is outside subquery rule scope");
    auto exists = std::make_shared<Exists>(sorted(input));
    auto exists_host = std::dynamic_pointer_cast<const Project>(optimizer.execute(project_expr(exists)));
    auto exists_result = std::dynamic_pointer_cast<const Exists>(std::dynamic_pointer_cast<const Alias>(exists_host->project_list()[0])->child());
    check(exists_result && exists_result->plan() == input && exists_result->expr_id() == exists->expr_id(), "generic SubqueryExpression branch includes Exists");
    auto inner = std::make_shared<ScalarSubquery>(sorted(input));
    auto inner_host = project_expr(inner);
    ProbeOptimizer nested;
    auto outer_result = scalar_of(nested.execute(project_expr(std::make_shared<ScalarSubquery>(inner_host))));
    check(nested.recursive_inputs.size() == 2 && scalar_of(outer_result->plan())->plan() == input, "nested subqueries recurse through this owner and optimize inner plan");
    auto boolean_project = project_expr(std::make_shared<And>(Literal::true_literal(), Literal::true_literal()));
    auto boolean_result = scalar_of(optimizer.execute(project_expr(std::make_shared<ScalarSubquery>(boolean_project))));
    const auto actual = std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Project>(boolean_result->plan())->project_list()[0]);
    check(actual->child()->fast_equals(*Literal::true_literal()), "recursive real RuleExecutor executes real BooleanSimplification");
}
void protected_aggregate_and_identity() {
    const auto a = attr(); const auto input = source(a);
    const auto aggregate = std::make_shared<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, input);
    auto scalar = std::make_shared<ScalarSubquery>(aggregate, Expression::Children{}, ExprId::new_expr_id(),
        Expression::Children{}, std::shared_ptr<const HintInfo>{}, true, false);
    ProbeOptimizer simple;
    const auto result = scalar_of(simple.execute(project_expr(scalar)));
    const auto preserved = std::dynamic_pointer_cast<const Aggregate>(result->plan());
    check(preserved && preserved->child() == input && simple.recursive_inputs.size() == 1 &&
        std::dynamic_pointer_cast<const Project>(simple.recursive_inputs[0]->child()), "COUNT marker protects aggregate while optimizing only reference projection over child");
    check(result->may_have_count_bug() == true && result->need_single_join() == false && result->expr_id() == scalar->expr_id(), "COUNT branch preserves scalar metadata");
    ProbeOptimizer changed;
    changed.recursive_action = [](const auto &boundary) -> Plan {
        auto projected = std::dynamic_pointer_cast<const Project>(boundary->child());
        Project::ProjectList fresh;
        for (const auto &old : projected->project_list()) fresh.push_back(std::make_shared<Alias>(old, "fresh"));
        return boundary->with_new_children({std::make_shared<Project>(fresh, projected->child())});
    };
    // Each independent optimizer/configuration gets fresh expression nodes:
    // source rule-ineffective pruning is cached on the previous plan instance.
    const auto fresh_marked = [&] {
        return std::make_shared<ScalarSubquery>(aggregate, Expression::Children{}, ExprId::new_expr_id(),
            Expression::Children{}, std::shared_ptr<const HintInfo>{}, true, false);
    };
    auto changed_result = scalar_of(changed.execute(project_expr(fresh_marked())));
    auto changed_aggregate = std::dynamic_pointer_cast<const Aggregate>(changed_result->plan());
    check(bool(changed_aggregate), "COUNT result retains Aggregate");
    auto restoration = std::dynamic_pointer_cast<const Project>(changed_aggregate->child());
    check(bool(restoration) && restoration->project_list().size() == 1, "COUNT restore Project has one field");
    auto restored_alias = std::dynamic_pointer_cast<const Alias>(restoration->project_list()[0]);
    check(restored_alias && restored_alias->expr_id() == a->expr_id() && restored_alias->child()->references().iterator()[0]->expr_id() != a->expr_id(),
        "aggregate input output IDs restored when recursive optimizer changes them");
    check(changed_aggregate->grouping_expressions()[0] == a && a->expr_id() != restored_alias->child()->references().iterator()[0]->expr_id(), "aggregate references remain original descriptors");
    auto selected = std::make_shared<Alias>(a, "selected");
    auto filtered = std::make_shared<Filter>(Literal::true_literal(), aggregate);
    auto aliased = std::make_shared<Project>(Project::ProjectList{selected}, filtered);
    auto projected_scalar = std::make_shared<ScalarSubquery>(aliased, Expression::Children{}, ExprId::new_expr_id(),
        Expression::Children{}, std::shared_ptr<const HintInfo>{}, true);
    auto projected_result = scalar_of(simple.execute(project_expr(projected_scalar)));
    const auto kept_project = std::dynamic_pointer_cast<const Project>(projected_result->plan());
    check(kept_project && kept_project->output()[0]->expr_id() == selected->expr_id() &&
        std::dynamic_pointer_cast<const Filter>(kept_project->child()), "PhysicalOperation projections and filters rebuilt above protected aggregate");
    OptimizerSettings disabled; disabled.prevent_constant_folding_for_count_bug = false;
    ProbeOptimizer no_protection(disabled);
    no_protection.execute(project_expr(fresh_marked()));
    check(no_protection.recursive_inputs[0]->child() == aggregate, "disabled protection sends whole subquery through owner");
    auto no_marker = std::make_shared<ScalarSubquery>(aggregate);
    ProbeOptimizer unmarked;
    unmarked.execute(project_expr(no_marker));
    check(unmarked.recursive_inputs[0]->child() == aggregate, "absent COUNT marker uses ordinary branch");
}
void invariants_and_failures() {
    const auto a = attr(); const auto input = source(a);
    ProbeOptimizer broken;
    broken.recursive_action = [&](const auto &) -> Plan { return input; };
    internal([&] { broken.execute(project_expr(std::make_shared<ScalarSubquery>(input))); }, "Subquery boundary");
    const auto aggregate = std::make_shared<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, input);
    auto marked = std::make_shared<ScalarSubquery>(aggregate, Expression::Children{}, ExprId::new_expr_id(),
        Expression::Children{}, std::shared_ptr<const HintInfo>{}, true);
    ProbeOptimizer wrong_arity;
    wrong_arity.recursive_action = [&](const auto &boundary) -> Plan {
        return boundary->with_new_children({std::make_shared<Project>(Project::ProjectList{}, input)});
    };
    internal([&] { wrong_arity.execute(project_expr(marked)); }, "input arity");
    ProbeOptimizer failure;
    failure.recursive_action = [](const auto &) -> Plan { throw std::runtime_error("recursive optimizer failure"); };
    try { failure.execute(project_expr(marked)); throw std::logic_error("failure swallowed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()) == "recursive optimizer failure", "recursive exception propagates unchanged"); }
}
}
int main() { cspark::test::initialize_planner_conf();
    try { ordinary_and_nested(); protected_aggregate_and_identity(); invariants_and_failures(); }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
    return 0;
}
