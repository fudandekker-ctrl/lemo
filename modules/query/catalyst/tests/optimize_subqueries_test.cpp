#include "gtest_runner.hpp"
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
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/plans/logical/subquery.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
using Plan = LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
class ProbeOptimizer final : public Optimizer {
public:using RecursiveAction=PlanningClosure<Ptr(const PlanningBorrow<const Subquery> &)>;
private:
    using StoredAction=FieldCodec<RecursiveAction>::Stored;
    struct GCArgs{BaseGCArgs base;std::tuple<std::vector<cppgc::Member<const Subquery>>,StoredAction> fields;};friend struct lemo::catalyst::NodeFactory<ProbeOptimizer>;
    static GCArgs prepare(PlanningOwnerAccess &access,OptimizerSettings settings={}){return {prepare_base(access,{},std::move(settings)),{std::vector<cppgc::Member<const Subquery>>{},FieldCodec<RecursiveAction>::store(access,RecursiveAction{})}};}
public:
    ProbeOptimizer(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Optimizer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Optimizer::Trace(v);fields_.Trace(v);}
    Ptr execute(const Ptr &plan)const override{
        auto access=CurrentAccess::get();if(const auto sub=access.cast<const Subquery>(plan)){
            fields_.get<0>().push_back(access.member(sub));auto action=FieldRead<StoredAction>::read(access,fields_.get<1>());if(action)return action(sub);
        }
        return Optimizer::execute(plan);
    }
    std::vector<Batch> default_batches()const override{return {{"Subquery",fixed_point(1),{make_node<OptimizeSubqueries>(*this)}},{"Boolean",once,{make_node<BooleanSimplification>()}}};}
    std::vector<PlanningBorrow<const Subquery>> recursive_inputs()const{auto access=CurrentAccess::get();return FieldRead<std::vector<cppgc::Member<const Subquery>>>::read(access,fields_.get<0>());}
    void recursive_action(RecursiveAction action)const{auto access=CurrentAccess::get();fields_.get<1>()=FieldCodec<RecursiveAction>::store(access,std::move(action));}
private:mutable PlanningFields<std::vector<cppgc::Member<const Subquery>>,StoredAction> fields_;
};
auto attr() { return make_node<AttributeReference>("a", duckdb::LogicalType::INTEGER); }
auto source(const AttributePtr &a) { return make_node<LocalRelation>(LogicalPlan::Attributes{a}); }
auto sorted(const Plan &p) { return make_node<Sort>(SortOrder::Ordering{}, true, p); }
auto project_expr(const Expression::Ptr &e) { return make_node<Project>(Project::ProjectList{make_node<Alias>(e, "s")}, make_node<OneRowRelation>()); }
auto scalar_of(const Plan &p) {
    auto project = CurrentAccess::get().cast<const Project>(p);
    check(bool(project), "host Project retained");
    auto alias = CurrentAccess::get().cast<const Alias>(project->project_list()[0]);
    auto scalar = CurrentAccess::get().cast<const ScalarSubquery>(alias->child());
    check(bool(scalar), "host ScalarSubquery retained"); return scalar;
}
template<class F> void internal(F action, const std::string &text) {
    try { action(); } catch (const CatalystInternalError &e) { check(std::string(e.what()).find(text) != std::string::npos, "internal invariant diagnostic"); return; }
    throw std::runtime_error("optimizer invariant accepted");
}
void ordinary_and_nested() {
    const auto a = attr(); const auto input = source(a);
    auto optimizer=make_node<ProbeOptimizer>();
    const auto id = ExprId::new_expr_id();
    auto sub = make_node<ScalarSubquery>(sorted(input), Expression::Children{}, id,
        Expression::Children{Literal::true_literal()}, std::shared_ptr<const HintInfo>{}, false, true);
    auto result = scalar_of(optimizer->execute(project_expr(sub)));
    check(result->plan() == input && result->expr_id() == id && result->join_cond() == sub->join_cond() &&
        result->may_have_count_bug() == false && result->need_single_join() == true, "ordinary recursion drops only top Sort and retains source subquery fields");
    check(optimizer->recursive_inputs().size() == 1, "same Optimizer virtual execute receives Subquery boundary");
    auto projection = make_node<Project>(Project::ProjectList{a}, sorted(input));
    auto through_project = scalar_of(optimizer->execute(project_expr(make_node<ScalarSubquery>(projection))));
    check(CurrentAccess::get().cast<const Project>(through_project->plan())->child() == input, "remove Sort through top Project chain");
    auto limit = make_node<GlobalLimit>(make_node<Literal>(duckdb::Value::INTEGER(1)), sorted(input));
    auto preserved = scalar_of(optimizer->execute(project_expr(make_node<ScalarSubquery>(limit))));
    check(preserved->plan() == limit && CurrentAccess::get().cast<const Sort>(limit->child()), "Sort below LIMIT remains semantically significant");
    const auto before = optimizer->recursive_inputs().size();
    check(make_node<Optimizer::OptimizeSubqueries>(*optimizer)->apply(sorted(input))->fast_equals(*sorted(input)) && optimizer->recursive_inputs().size() == before,
        "ordinary query Sort is outside subquery rule scope");
    auto exists = make_node<Exists>(sorted(input));
    auto exists_host = CurrentAccess::get().cast<const Project>(optimizer->execute(project_expr(exists)));
    auto exists_result = CurrentAccess::get().cast<const Exists>(CurrentAccess::get().cast<const Alias>(exists_host->project_list()[0])->child());
    check(exists_result && exists_result->plan() == input && exists_result->expr_id() == exists->expr_id(), "generic SubqueryExpression branch includes Exists");
    auto inner = make_node<ScalarSubquery>(sorted(input));
    auto inner_host = project_expr(inner);
    auto nested=make_node<ProbeOptimizer>();
    auto outer_result = scalar_of(nested->execute(project_expr(make_node<ScalarSubquery>(inner_host))));
    check(nested->recursive_inputs().size() == 2 && scalar_of(outer_result->plan())->plan() == input, "nested subqueries recurse through this owner and optimize inner plan");
    auto boolean_project = project_expr(make_node<And>(Literal::true_literal(), Literal::true_literal()));
    auto boolean_result = scalar_of(optimizer->execute(project_expr(make_node<ScalarSubquery>(boolean_project))));
    const auto actual = CurrentAccess::get().cast<const Alias>(CurrentAccess::get().cast<const Project>(boolean_result->plan())->project_list()[0]);
    check(actual->child()->fast_equals(*Literal::true_literal()), "recursive real RuleExecutor executes real BooleanSimplification");
}
void dynamic_pruning_retains_optimized_build() {
    const auto build_key = attr();
    const auto pruning_key = make_node<AttributeReference>("probe", duckdb::LogicalType::INTEGER);
    const auto optimized_build = sorted(source(build_key));
    const auto dynamic = make_node<DynamicPruningSubquery>(pruning_key, optimized_build,
        Expression::Children{build_key}, std::vector<int32_t>{0}, true, ExprId::new_expr_id());
    auto optimizer = make_node<ProbeOptimizer>();
    const auto result = CurrentAccess::get().cast<const Filter>(optimizer->execute(
        make_node<Filter>(dynamic, source(pruning_key))));
    const auto preserved = CurrentAccess::get().cast<const DynamicPruningSubquery>(result->condition());
    check(preserved == dynamic && preserved->build_plan() == optimized_build &&
        preserved->expr_id() == dynamic->expr_id() && optimizer->recursive_inputs().empty(),
        "OptimizeSubqueries must preserve exact optimized DPP build identity and top Sort for broadcast reuse");
}
void protected_aggregate_and_identity() {
    const auto a = attr(); const auto input = source(a);
    const auto aggregate = make_node<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, input);
    auto scalar = make_node<ScalarSubquery>(aggregate, Expression::Children{}, ExprId::new_expr_id(),
        Expression::Children{}, std::shared_ptr<const HintInfo>{}, true, false);
    auto simple=make_node<ProbeOptimizer>();
    const auto result = scalar_of(simple->execute(project_expr(scalar)));
    const auto preserved = CurrentAccess::get().cast<const Aggregate>(result->plan());
    check(preserved && preserved->child() == input && simple->recursive_inputs().size() == 1 &&
        CurrentAccess::get().cast<const Project>(simple->recursive_inputs().at(0)->child()), "COUNT marker protects aggregate while optimizing only reference projection over child");
    check(result->may_have_count_bug() == true && result->need_single_join() == false && result->expr_id() == scalar->expr_id(), "COUNT branch preserves scalar metadata");
    auto changed=make_node<ProbeOptimizer>();
    auto access=CurrentAccess::get();changed->recursive_action(ProbeOptimizer::RecursiveAction::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const PlanningBorrow<const Subquery> &boundary)->Plan{
        auto projected = CurrentAccess::get().cast<const Project>(boundary->child());
        Project::ProjectList fresh;
        for (const auto &old : projected->project_list()) fresh.push_back(make_node<Alias>(old, "fresh"));
        return boundary->with_new_children({make_node<Project>(fresh, projected->child())});
    }));
    // Each independent optimizer/configuration gets fresh expression nodes:
    // source rule-ineffective pruning is cached on the previous plan instance.
    const auto fresh_marked = [&] {
        return make_node<ScalarSubquery>(aggregate, Expression::Children{}, ExprId::new_expr_id(),
            Expression::Children{}, std::shared_ptr<const HintInfo>{}, true, false);
    };
    auto changed_result = scalar_of(changed->execute(project_expr(fresh_marked())));
    auto changed_aggregate = CurrentAccess::get().cast<const Aggregate>(changed_result->plan());
    check(bool(changed_aggregate), "COUNT result retains Aggregate");
    auto restoration = CurrentAccess::get().cast<const Project>(changed_aggregate->child());
    check(bool(restoration) && restoration->project_list().size() == 1, "COUNT restore Project has one field");
    auto restored_alias = CurrentAccess::get().cast<const Alias>(restoration->project_list()[0]);
    check(restored_alias && restored_alias->expr_id() == a->expr_id() && restored_alias->child()->references().iterator().at(0)->expr_id() != a->expr_id(),
        "aggregate input output IDs restored when recursive optimizer changes them");
    check(changed_aggregate->grouping_expressions().at(0) == a && a->expr_id() != restored_alias->child()->references().iterator().at(0)->expr_id(), "aggregate references remain original descriptors");
    auto selected = make_node<Alias>(a, "selected");
    auto filtered = make_node<Filter>(Literal::true_literal(), aggregate);
    auto aliased = make_node<Project>(Project::ProjectList{selected}, filtered);
    auto projected_scalar = make_node<ScalarSubquery>(aliased, Expression::Children{}, ExprId::new_expr_id(),
        Expression::Children{}, std::shared_ptr<const HintInfo>{}, true);
    auto projected_result = scalar_of(simple->execute(project_expr(projected_scalar)));
    const auto kept_project = CurrentAccess::get().cast<const Project>(projected_result->plan());
    check(kept_project && kept_project->output().at(0)->expr_id() == selected->expr_id() &&
        CurrentAccess::get().cast<const Filter>(kept_project->child()), "PhysicalOperation projections and filters rebuilt above protected aggregate");
    OptimizerSettings disabled; disabled.prevent_constant_folding_for_count_bug = false;
    auto no_protection=make_node<ProbeOptimizer>(disabled);
    no_protection->execute(project_expr(fresh_marked()));
    check(no_protection->recursive_inputs().at(0)->child() == aggregate, "disabled protection sends whole subquery through owner");
    auto no_marker = make_node<ScalarSubquery>(aggregate);
    auto unmarked=make_node<ProbeOptimizer>();
    unmarked->execute(project_expr(no_marker));
    check(unmarked->recursive_inputs().at(0)->child() == aggregate, "absent COUNT marker uses ordinary branch");
}
void invariants_and_failures() {
    const auto a = attr(); const auto input = source(a);
    auto broken=make_node<ProbeOptimizer>();
    auto access=CurrentAccess::get();broken->recursive_action(ProbeOptimizer::RecursiveAction::make(access,Plan(input),[](PlanningOwnerAccess &,const Plan &captured,const PlanningBorrow<const Subquery> &)->Plan{return captured;}));
    internal([&] { broken->execute(project_expr(make_node<ScalarSubquery>(input))); }, "Subquery boundary");
    const auto aggregate = make_node<Aggregate>(Expression::Children{a}, Aggregate::AggregateList{a}, input);
    auto marked = make_node<ScalarSubquery>(aggregate, Expression::Children{}, ExprId::new_expr_id(),
        Expression::Children{}, std::shared_ptr<const HintInfo>{}, true);
    auto wrong_arity=make_node<ProbeOptimizer>();
    wrong_arity->recursive_action(ProbeOptimizer::RecursiveAction::make(access,Plan(input),[](PlanningOwnerAccess &,const Plan &input,const PlanningBorrow<const Subquery> &boundary)->Plan{
        return boundary->with_new_children({make_node<Project>(Project::ProjectList{}, input)});
    }));
    internal([&] { wrong_arity->execute(project_expr(marked)); }, "input arity");
    auto failure=make_node<ProbeOptimizer>();
    failure->recursive_action(ProbeOptimizer::RecursiveAction::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const PlanningBorrow<const Subquery> &)->Plan{throw std::runtime_error("recursive optimizer failure");}));
    try { failure->execute(project_expr(marked)); throw std::logic_error("failure swallowed"); }
    catch (const std::runtime_error &e) { check(std::string(e.what()) == "recursive optimizer failure", "recursive exception propagates unchanged"); }
}
}

TEST(CatalystOptimizeSubqueries, OrdinaryAndNested) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { ordinary_and_nested(); });
}

TEST(CatalystOptimizeSubqueries, PreparationPatternsFollowNestedPlanReplacements) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) {
        const auto a = attr();
        const auto input = source(a);
        const auto sub = make_node<ScalarSubquery>(input);
        const auto outer = project_expr(make_node<ScalarSubquery>(project_expr(sub)));
        const auto targets = {TreePattern::WINDOW, TreePattern::SPECIFIED_WINDOW_FRAME, TreePattern::ROUND_BASE};
        EXPECT_FALSE(outer->tree_pattern_bits().contains_any_pattern(targets));

        auto frame = make_node<SpecifiedWindowFrame>(RowFrame, make_node<UnboundedPreceding>(), make_node<CurrentRow>());
        auto spec = make_node<WindowSpecDefinition>(Expression::Children{}, SortOrder::Ordering{}, frame);
        auto alias = make_node<Alias>(make_node<WindowExpression>(a, spec), "win");
        auto window = make_node<Window>(Window::WindowExpressions{alias}, Expression::Children{}, SortOrder::Ordering{}, input);
        auto replacement = make_node<Project>(Project::ProjectList{a}, window);
        auto rewritten = outer->transform_all_expressions_with_subqueries(
            [&](const Expression::Ptr &expr) -> std::optional<Expression::Ptr> {
                if (expr == sub) return sub->with_new_plan(replacement);
                return {};
            });
        EXPECT_TRUE(rewritten->tree_pattern_bits().contains_all_patterns({TreePattern::WINDOW, TreePattern::SPECIFIED_WINDOW_FRAME}));
        EXPECT_FALSE(outer->tree_pattern_bits().contains_any_pattern(targets));
        EXPECT_FALSE(make_node<UnspecifiedFrame>()->tree_pattern_bits().contains_pattern(TreePattern::SPECIFIED_WINDOW_FRAME));

        auto round = make_node<Round>(a);
        auto nested = project_expr(make_node<ScalarSubquery>(project_expr(round)));
        EXPECT_TRUE(nested->tree_pattern_bits().contains_pattern(TreePattern::ROUND_BASE));
        EXPECT_TRUE(make_node<BRound>(a)->has_own_pattern(TreePattern::ROUND_BASE));
    });
}

TEST(CatalystOptimizeSubqueries, DynamicPruningRetainsOptimizedBuild) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { dynamic_pruning_retains_optimized_build(); });
}

TEST(CatalystOptimizeSubqueries, ProtectedAggregateAndIdentity) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { protected_aggregate_and_identity(); });
}

TEST(CatalystOptimizeSubqueries, InvariantsAndFailures) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { invariants_and_failures(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
