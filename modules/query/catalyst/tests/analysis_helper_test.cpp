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
#include "lemo/catalyst/plans/logical/analysis_helper.hpp"
#include "lemo/catalyst/plans/logical/hints.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <thread>

namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) { auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...); }
template<class T,class U> auto cast(const U &value) { auto access=CurrentAccess::get();return access.template cast<T>(value); }
class Plan : public AnalysisHelper<Plan> {
protected:
    Plan(PlanningOwnerAccess &access,PreparedOrigin &&origin) noexcept : AnalysisHelper(access,std::move(origin)) {}
public:
    virtual bool resolved() const {
        const auto exprs=expressions();const auto descendants=children();
        return std::all_of(exprs.begin(), exprs.end(), [](const auto &e) { return e->resolved(); }) &&
            std::all_of(descendants.begin(), descendants.end(), [](const auto &c) { return c->resolved(); });
    }
};
using Ptr = Plan::Ptr;
using Expr = Expression::Ptr;
using Exprs = Plan::Expressions;
using Attrs = Plan::Attributes;
using Children = Plan::Children;
void check(bool value, const std::string &message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) { if (std::string(error.what()).find(message) != std::string::npos) return; throw; }
    throw std::runtime_error("expected error: " + message);
}
class ExpressionProbe final : public LeafExpression {
private:
    struct GCArgs { PreparedOrigin origin;PreparedChildren children;std::tuple<int> fields; };
    friend struct NodeFactory<ExpressionProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,int token) { return {capture_origin(),prepare_children(access,{}),{token}}; }
public:
    ExpressionProbe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { LeafExpression::Trace(v);fields_.Trace(v); }
    int token() const { return fields_.get<0>(); }
    bool nullable() const override { return false; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "ExpressionProbe"; }
    std::string arg_string(int32_t) const override { return std::to_string(fields_.get<0>()); }
    std::string code_arguments() const override { return std::to_string(fields_.get<0>()); }
    JsonFields json_fields() const override { return {{"token", std::to_string(fields_.get<0>())}}; }
protected:
    bool same_parameters(const Expression &other) const override { return fields_.get<0>() == dynamic_cast<const ExpressionProbe &>(other).fields_.get<0>(); }
    size_t parameter_hash() const override { return fields_.get<0>(); }
    Expr copy_with_children(Expression::Children) const override { return make<ExpressionProbe>(fields_.get<0>()); }
private:
    PlanningFields<int> fields_;
};
class Relation final : public Plan {
private:
    using StoredAttrs=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin;std::tuple<StoredAttrs,std::vector<cppgc::Member<const Plan>>> fields; };
    friend struct NodeFactory<Relation>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attrs attributes={}) {return {capture_origin(),{FieldCodec<Attrs>::store(access,std::move(attributes)),{}}};}
public:
    Relation(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Plan(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Plan::Trace(v);fields_.Trace(v); }
    PlanningChildrenView<const Plan> children() const override { return member_view(fields_.get<1>()); }
    Attrs output() const override { auto access=CurrentAccess::get();return FieldRead<StoredAttrs>::read(access,fields_.get<0>()); }
    AttributeSet produced_attributes() const override { return output_set(); }
    std::string node_name() const override { return "Relation"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { const auto attrs=output();return {attrs.begin(),attrs.end()}; }
    Ptr copy_with_expressions(Exprs expressions) const override {
        Attrs attributes;
        for (const auto &e : expressions) {
            auto a = cast<const Attribute>(e);
            if (!a) throw std::logic_error("Relation expression requires Attribute");
            attributes.push_back(std::move(a));
        }
        return make<Relation>(std::move(attributes));
    }
    Ptr copy_with_children(Children) const override { return make<Relation>(output()); }
    bool same_parameters(const Plan &other) const override {
        const auto &r = dynamic_cast<const Relation &>(other);
        if (output().size() != r.output().size()) return false;
        for (size_t i = 0; i < output().size(); ++i) if (!output()[i]->fast_equals(*r.output()[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t hash = 0; for (const auto &a : output()) hash ^= a->hash_code() + (hash << 6); return hash; }
private:
    PlanningFields<StoredAttrs,std::vector<cppgc::Member<const Plan>>> fields_;
};
class Project final : public Plan {
private:
    using StoredExprs=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin;std::tuple<StoredExprs,std::vector<cppgc::Member<const Plan>>,bool> fields; };
    friend struct NodeFactory<Project>;
    static GCArgs prepare(PlanningOwnerAccess &access,Exprs expressions,Ptr child,bool available=true) {
        return {capture_origin(),{FieldCodec<Exprs>::store(access,std::move(expressions)),{access.member(child)},available}};
    }
    Exprs stored_expressions() const {auto access=CurrentAccess::get();return FieldRead<StoredExprs>::read(access,fields_.get<0>());}
public:
    Project(PlanningOwnerAccess &access,GCArgs &&args) noexcept : Plan(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {Plan::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Plan> children() const override {return member_view(fields_.get<1>());}
    bool resolved() const override { return fields_.get<2>() && Plan::resolved(); }
    Attrs output() const override {
        if (!fields_.get<2>()) throw std::runtime_error("unresolved output access");
        Attrs attrs;
        for (const auto &e : stored_expressions()) if (const auto *named = dynamic_cast<const NamedExpression *>(e.operator->())) attrs.push_back(named->to_attribute());
        return attrs;
    }
    std::string node_name() const override { return "Project"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Exprs expression_arguments() const override { return stored_expressions(); }
    Ptr copy_with_expressions(Exprs expressions) const override { return make<Project>(std::move(expressions), children()[0], fields_.get<2>()); }
    Ptr copy_with_children(Children children) const override { return make<Project>(stored_expressions(), children.at(0), fields_.get<2>()); }
    bool same_parameters(const Plan &other) const override {
        const auto &p = dynamic_cast<const Project &>(other);
        if (fields_.get<2>() != p.fields_.get<2>() || stored_expressions().size() != p.stored_expressions().size()) return false;
        for (size_t i = 0; i < stored_expressions().size(); ++i) if (!stored_expressions()[i]->fast_equals(*p.stored_expressions()[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { size_t hash = fields_.get<2>(); for (const auto &e : stored_expressions()) hash ^= e->hash_code() + (hash << 6); return hash; }
private:
    PlanningFields<StoredExprs,std::vector<cppgc::Member<const Plan>>,bool> fields_;
};
class SubqueryProbe final : public SubqueryExpression<Plan> {
private:
    struct GCArgs { PreparedBase base; };
    friend struct NodeFactory<SubqueryProbe>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanPtr plan,Expressions outer={},ExprId id=ExprId::new_expr_id(),Expressions join={},std::shared_ptr<const HintInfo> hint={}) {
        return {prepare_base(access,std::move(plan),std::move(outer),id,std::move(join),std::move(hint))};
    }
public:
    SubqueryProbe(PlanningOwnerAccess &access,GCArgs &&args) noexcept : SubqueryExpression(access,std::move(args.base)) {}
    PlanningBorrow<const PlanExpression<Plan>> with_new_plan(PlanPtr plan) const override {
        return make<SubqueryProbe>(std::move(plan), outer_attrs(), expr_id(), join_cond(), hint());
    }
    PlanningBorrow<const SubqueryExpression> with_new_outer_attrs(Expressions outer) const override {
        return make<SubqueryProbe>(plan(), std::move(outer), expr_id(), join_cond(), hint());
    }
    PlanningBorrow<const SubqueryExpression> with_new_hint(std::shared_ptr<const HintInfo> hint) const override {
        return make<SubqueryProbe>(plan(), outer_attrs(), expr_id(), join_cond(), std::move(hint));
    }
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "SubqueryProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &other) const override {
        const auto &q = dynamic_cast<const SubqueryProbe &>(other);
        return expr_id() == q.expr_id() && outer_attrs().size() == q.outer_attrs().size() && join_cond().size() == q.join_cond().size() && plan()->fast_equals(*q.plan());
    }
    size_t parameter_hash() const override { return expr_id().hash_code() ^ plan()->hash_code() ^ outer_attrs().size(); }
    Expr copy_with_children(Expressions expressions) const override {
        check(expressions.size() == children().size(), "subquery child count");
        Expressions outer(expressions.begin(), expressions.begin() + outer_attrs().size());
        Expressions join(expressions.begin() + outer_attrs().size(), expressions.end());
        return make<SubqueryProbe>(plan(), std::move(outer), expr_id(), std::move(join), hint());
    }
};
class NonSubqueryPlanExpression final : public PlanExpression<Plan> {
private:
    struct GCArgs {PreparedOrigin origin;std::tuple<cppgc::Member<const Plan>,std::vector<cppgc::Member<const Expression>>> fields;};
    friend struct NodeFactory<NonSubqueryPlanExpression>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanPtr plan) {return {capture_origin(),{access.member(plan),{}}};}
public:
    NonSubqueryPlanExpression(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanExpression(access,std::move(args.origin)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {PlanExpression::Trace(v);fields_.Trace(v);}
    PlanPtr plan() const override {auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    ExprId expr_id() const override { return ExprId(0); }
    PlanningChildrenView<const Expression> children() const override {return member_view(fields_.get<1>());}
    PlanningBorrow<const PlanExpression> with_new_plan(PlanPtr plan) const override { return make<NonSubqueryPlanExpression>(std::move(plan)); }
    bool nullable() const override { return true; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    std::string node_name() const override { return "NonSubqueryPlanExpression"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &other) const override { return plan()->fast_equals(*dynamic_cast<const NonSubqueryPlanExpression &>(other).plan()); }
    size_t parameter_hash() const override { return plan()->hash_code(); }
    Expr copy_with_children(Expression::Children) const override { return make<NonSubqueryPlanExpression>(plan()); }
private:
    PlanningFields<cppgc::Member<const Plan>,std::vector<cppgc::Member<const Expression>>> fields_;
};
Ptr source() { return make<Relation>(); }
Ptr project(Ptr child, int token = 0) { return make<Project>(Exprs{make<ExpressionProbe>(token)}, std::move(child)); }
void resolve_and_analyzed_contracts() {
    auto partial = project(source()), root = project(partial);
    check(root->resolved() && !root->analyzed(), "resolved must remain distinct from analyzed");
    for (int mode = 0; mode < 3; ++mode) {
        int calls = 0;
        auto rule = [&](const Ptr &p) -> std::optional<Ptr> { if (dynamic_cast<const Project *>(p.operator->())) ++calls; return {}; };
        if (mode == 0) root->resolve_operators(rule);
        if (mode == 1) root->resolve_operators_down(rule);
        if (mode == 2) root->resolve_operators_up(rule);
        check(calls == 2, "resolve operators recurse over unresolved analysis state");
    }
    int calls = 0;
    auto expression_rule = [&](const Expr &e) -> std::optional<Expr> {
        if (const auto *probe = dynamic_cast<const ExpressionProbe *>(e.operator->())) { ++calls; return make<ExpressionProbe>(probe->token() + 1); }
        return {};
    };
    root->resolve_expressions(expression_rule); check(calls == 2, "resolve expressions recurse");
    partial->set_analyzed(); calls = 0;
    auto changed = root->resolve_expressions(expression_rule);
    check(calls == 1 && changed->children()[0] == partial && partial->analyzed() && !changed->analyzed(), "partially analyzed child must stay shared/skipped");
    root->set_analyzed();
    check(!root->exists([](const Ptr &p) { return !p->analyzed(); }), "setAnalyzed recurses through ordinary children");
    calls = 0;
    root->resolve_expressions(expression_rule);
    root->resolve_expressions_down(expression_rule); root->resolve_expressions_up(expression_rule);
    root->resolve_operators([&](const Ptr &) -> std::optional<Ptr> { ++calls; return {}; });
    check(calls == 0, "fully analyzed subtree must skip all resolve variants");
    auto cloned = root->clone();
    check(cloned != root && cloned->fast_equals(*root) && cloned->analyzed() && cloned->children()[0]->analyzed(), "clone preserves analyzed recursively");
    auto copied = root->map_expressions([](const Expr &) -> Expr { return make<ExpressionProbe>(99); });
    check(!copied->analyzed() && copied->children()[0]->analyzed(), "normal rewrite clears only newly constructed analysis state");
    auto branch = project(source()); branch->set_analyzed();
    auto unmarked = project(branch)->clone();
    check(!unmarked->analyzed() && unmarked->children()[0]->analyzed(), "clone preserves partial analyzed state");
    auto pristine = project(project(source()));
    std::vector<std::string> down, up;
    pristine->resolve_operators_down([&](const Ptr &p) -> std::optional<Ptr> { down.push_back(p->node_name()); return {}; });
    pristine->resolve_operators_up([&](const Ptr &p) -> std::optional<Ptr> { up.push_back(p->node_name()); return {}; });
    check(down == std::vector<std::string>{"Project", "Project", "Relation"} && up == std::vector<std::string>{"Relation", "Project", "Project"}, "resolve directionality");
}
void context_and_transform_contracts() {
    AnalysisHelperContext::TestingScope testing(true);
    auto plan = project(source());
    const auto nop = [](const Ptr &) -> std::optional<Ptr> { return {}; };
    const auto expr_nop = [](const Expr &) -> std::optional<Expr> { return {}; };
    plan->transform(nop); plan->transform_up(nop); plan->transform_down(nop); plan->transform_all_expressions(expr_nop);
    AnalysisHelperContext::mark_in_analyzer([&] {
        rejects([&] { plan->transform(nop); }, "called in Analyzer");
        rejects([&] { plan->transform_up(nop); }, "called in Analyzer");
        rejects([&] { plan->transform_down(nop); }, "called in Analyzer");
        rejects([&] { plan->transform_all_expressions(expr_nop); }, "called in Analyzer");
        const TreeNode<Plan> &tree_base = *plan;
        const QueryPlan<Plan> &plan_base = *plan;
        rejects([&] { tree_base.transform(nop); }, "called in Analyzer");
        rejects([&] { plan_base.transform_all_expressions(expr_nop); }, "called in Analyzer");
        plan->resolve_operators([&](const Ptr &p) -> std::optional<Ptr> { p->transform(nop); source()->transform(nop); return {}; });
        plan->resolve_expressions([&](const Expr &) -> std::optional<Expr> { source()->transform_up(nop); return {}; });
        AnalysisHelperContext::allow_invoking_transforms_in_analyzer([&] { plan->transform_down(nop); plan->transform_all_expressions(expr_nop); });
        check(AnalysisHelperContext::in_analyzer() == 1 && AnalysisHelperContext::resolve_operator_depth() == 0, "nested scopes must restore independent depths");
        AnalysisHelperContext::mark_in_analyzer([&] { check(AnalysisHelperContext::in_analyzer() == 2, "nested analyzer depth"); });
        rejects([&] { plan->resolve_operators([](const Ptr &) -> std::optional<Ptr> { throw std::runtime_error("resolution failed"); }); }, "resolution failed");
        check(AnalysisHelperContext::resolve_operator_depth() == 0, "resolve depth restores on exception");
        rejects([&] { plan->transform(nop); }, "called in Analyzer");
    });
    rejects([&] { AnalysisHelperContext::mark_in_analyzer([] { throw std::runtime_error("analyzer failed"); }); }, "analyzer failed");
    check(AnalysisHelperContext::in_analyzer() == 0, "analyzer depth restores on exception");
    bool isolated = false;
    AnalysisHelperContext::mark_in_analyzer([&] {
        std::thread thread([&] {
            isolated = AnalysisHelperContext::in_analyzer() == 0 && AnalysisHelperContext::testing();
            AnalysisHelperContext::mark_in_analyzer([&] {
                isolated = isolated && AnalysisHelperContext::in_analyzer() == 1 &&
                    AnalysisHelperContext::resolve_operator_depth() == 0;
            });
        });
        thread.join();
        check(AnalysisHelperContext::in_analyzer() == 1,"native worker cannot change owner analyzer scope");
        rejects([&] { plan->transform(nop); }, "called in Analyzer");
    });
    check(isolated, "analysis state thread isolation");
    {
        AnalysisHelperContext::TestingScope production(false);
        AnalysisHelperContext::mark_in_analyzer([&] { plan->transform(nop); });
    }
    check(AnalysisHelperContext::testing(), "test configuration scope restoration");
}
void metadata_pruning_contracts() {
    Origin origin; origin.line = 5; origin.start_position = 9;
    auto root = CurrentOrigin::with_origin(origin, [] { return project(source()); });
    root->set_tag_value(TreeNodeTag<std::string>{"tag"}, std::string("kept"));
    auto changed = root->resolve_operators_down([](const Ptr &p) -> std::optional<Ptr> {
        if (dynamic_cast<const Project *>(p.operator->())) return make<Project>(Exprs{make<ExpressionProbe>(1)}, p->children()[0]);
        return {};
    });
    check(changed->origin().line == 5 && changed->get_tag_value(TreeNodeTag<std::string>{"tag"}) == "kept", "resolve Origin/tag inheritance");
    auto equal = root->resolve_operators_down([](const Ptr &p) -> std::optional<Ptr> { return p->clone(); });
    check(equal == root, "equal preorder replacement keeps original");
    int calls = 0;
    auto nop = [&](const Ptr &) -> std::optional<Ptr> { ++calls; return {}; };
    root->resolve_operators_up_with_pruning([](const auto &) { return false; }, unknown_rule_id, nop);
    check(calls == 0, "condition prunes before traversal");
    root->resolve_operators_up_with_pruning([](const auto &) { return true; }, RuleId(0), nop);
    check(calls == 2, "known rule first traversal");
    root->resolve_operators_up_with_pruning([](const auto &) { return true; }, RuleId(0), nop);
    check(calls == 2, "ineffective known rule skips subtree");
    root->resolve_operators_up(nop); root->resolve_operators_up(nop);
    check(calls == 6, "unknown rule never caches ineffectiveness");
    rejects([&] { root->resolve_operators_down([](const Ptr &) -> std::optional<Ptr> { return Ptr{}; }); }, "null analysis rule");
}
void output_and_subquery_contracts() {
    AnalysisHelperContext::TestingScope testing(true);
    auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto relation = make<Relation>(Attrs{a});
    auto inner = make<Project>(Exprs{a}, relation);
    auto root = make<Project>(Exprs{a}, inner);
    inner->set_analyzed();
    int calls = 0;
    auto rule = [&](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> { ++calls; return {}; };
    AnalysisHelperContext::mark_in_analyzer([&] { root->resolve_operators_up_with_new_output(rule); });
    check(calls == 1, "output resolver skips analyzed children");
    root->set_analyzed(); calls = 0; root->resolve_operators_up_with_new_output(rule);
    check(calls == 0, "output resolver skips analyzed root");
    auto unbound = make<Project>(Exprs{}, make<Relation>(Attrs{a}), false);
    auto changed = unbound->resolve_operators_up_with_new_output([&](const Ptr &p) -> std::optional<std::pair<Ptr, Plan::AttrMapping>> {
        if (dynamic_cast<const Relation *>(p.operator->())) return std::make_pair(make<Relation>(Attrs{b}), Plan::AttrMapping{{a, b}});
        return {};
    });
    check(!changed->resolved() && changed->children()[0]->output().at(0)->expr_id() == b->expr_id(), "unresolved nodes must not expose output during resolution");
    auto nested = project(source());
    auto subquery = make<SubqueryProbe>(nested, Exprs{a}, ExprId(42), Exprs{b});
    check(subquery->children().size() == 2 && subquery->references().contains(*a) && !subquery->references().contains(*b) && subquery->is_correlated(),
        "subquery join condition differs from correlated outer references");
    check(subquery->resolved() && !subquery->with_new_plan(unbound)->resolved(), "subquery resolution includes plan state");
    auto hint = std::make_shared<const HintInfo>(HintInfo{BROADCAST});
    auto hinted = make<SubqueryProbe>(nested, Exprs{a}, ExprId(43), Exprs{b}, hint);
    check(hinted->hint() && hinted->hint() != hint && hinted->hint()->strategy == BROADCAST, "subquery normalizes caller-owned HintInfo to its own immutable value");
    auto replacement_hint = std::make_shared<const HintInfo>(HintInfo{NO_BROADCAST_HASH});
    auto rehinted = hinted->with_new_hint(replacement_hint);
    check(rehinted->hint() && rehinted->hint() != replacement_hint && rehinted->hint()->strategy == NO_BROADCAST_HASH && rehinted->plan() == nested && rehinted->expr_id() == hinted->expr_id() &&
        rehinted->outer_attrs() == hinted->outer_attrs() && rehinted->join_cond() == hinted->join_cond(), "hint replacement preserves all subquery fields");
    check(!hinted->with_new_hint({})->hint() && hinted->hint()->strategy == BROADCAST, "removing hint keeps original subquery immutable");
    auto outer = make<Project>(Exprs{subquery}, source());
    calls = 0;
    outer->resolve_operators_up_with_subqueries_and_pruning([](const auto &) { return true; }, unknown_rule_id,
        [&](const Ptr &p) -> std::optional<Ptr> { if (dynamic_cast<const Project *>(p.operator->())) ++calls; return {}; });
    check(calls == 2, "resolve visits SubqueryExpression plans");
    auto non_subquery = make<Project>(Exprs{make<NonSubqueryPlanExpression>(nested)}, source());
    calls = 0;
    non_subquery->resolve_operators_up_with_subqueries_and_pruning([](const auto &) { return true; }, unknown_rule_id,
        [&](const Ptr &p) -> std::optional<Ptr> { if (dynamic_cast<const Project *>(p.operator->())) ++calls; return {}; });
    check(calls == 1, "analysis subquery visitor must not enter generic PlanExpression");
    nested->set_analyzed(); calls = 0;
    outer->resolve_operators_up_with_subqueries_and_pruning([](const auto &) { return true; }, unknown_rule_id,
        [&](const Ptr &p) -> std::optional<Ptr> { if (dynamic_cast<const Project *>(p.operator->())) ++calls; return {}; });
    check(calls == 1, "analyzed subquery root is skipped");
    auto other_nested = project(source());
    auto marked_outer = make<Project>(Exprs{make<SubqueryProbe>(other_nested)}, source());
    marked_outer->set_analyzed();
    check(!other_nested->analyzed(), "setAnalyzed ordinary-child recursion does not mark embedded plans");
    auto correlated_plan = make<Project>(Exprs{make<OuterReference>(a)}, source());
    auto correlated = make<Project>(Exprs{make<SubqueryProbe>(correlated_plan)}, source());
    AnalysisHelperContext::mark_in_analyzer([&] {
        auto rewritten = correlated->rewrite_attrs(AttributeMap<AttributePtr>({{a, b}}));
        const auto &query = dynamic_cast<const SubqueryProbe &>(*rewritten->expressions()[0]);
        const auto &reference = dynamic_cast<const OuterReference &>(*query.plan()->expressions()[0]);
        check(reference.expr_id() == b->expr_id(), "outer reference rewrite opens transform permission inside analyzer");
    });
}
void subquery_scope_contracts() {
    using Queries = SubqueryExpression<Plan>;
    auto a = make<AttributeReference>("a", duckdb::LogicalType::INTEGER);
    auto b = make<AttributeReference>("b", duckdb::LogicalType::INTEGER);
    auto local = project(source());
    auto correlated = make<SubqueryProbe>(local, Exprs{a});
    auto wrapped = make<Alias>(correlated, "q");
    check(Queries::has_subquery(*wrapped) && Queries::has_correlated_subquery(*wrapped),
        "companion search follows ordinary expression wrappers");
    auto join_only = make<SubqueryProbe>(local, Exprs{}, ExprId(71), Exprs{a});
    check(Queries::has_subquery(*join_only) && !Queries::has_correlated_subquery(*join_only),
        "join conditions alone do not establish correlation");
    auto inner = make<Project>(Exprs{correlated}, source());
    auto independent = make<SubqueryProbe>(inner);
    check(!Queries::has_correlated_subquery(*independent), "nested plan correlation belongs to its own scope");
    auto generic = make<NonSubqueryPlanExpression>(inner);
    check(!Queries::has_subquery(*generic) && !Queries::has_correlated_subquery(*generic),
        "generic PlanExpression and inner-plan pattern bits are not subquery identity");
    auto nested_child = make<SubqueryProbe>(local, Exprs{}, ExprId(72), Exprs{wrapped});
    check(Queries::has_correlated_subquery(*nested_child), "search still enters expression children of an uncorrelated subquery");

    auto outer = make<OuterReference>(a);
    auto alias = make<Alias>(outer, "outer_a");
    check(SubExprUtils::contains_outer(*alias) && !SubExprUtils::contains_outer(*a), "outer references found through wrappers");
    auto stripped = SubExprUtils::strip_outer_reference(*alias);
    check(cast<const Alias>(stripped)->child() == a &&
        cast<const Alias>(stripped)->expr_id() == alias->expr_id(), "stripping retains alias identity and original attribute");
    auto sequence = SubExprUtils::strip_outer_references(Exprs{outer,b,outer});
    check(sequence == Exprs({a,b,a}) && SubExprUtils::strip_outer_references(Exprs{}).empty(),
        "sequence strip preserves order, duplicates and empty input");
    auto rewrapped = SubExprUtils::wrap_outer_reference(*stripped);
    check(rewrapped->fast_equals(*alias) && SubExprUtils::wrap_outer_reference(*alias) == alias,
        "wrap preserves existing opaque OuterReference leaves");
    auto with_outer = make<Project>(Exprs{alias}, source());
    auto parent = make<Project>(Exprs{b}, with_outer);
    check(SubExprUtils::has_outer_references(*parent), "plan search enters ordinary children");
    auto clean = SubExprUtils::strip_outer_references(*parent);
    check(!SubExprUtils::has_outer_references(*clean) && SubExprUtils::has_outer_references(*parent),
        "plan strip is immutable and visits ordinary descendant expressions");
    check(SubExprUtils::strip_outer_references(*clean) == clean, "pattern pruning retains clean plan identity");
    auto hidden = make<SubqueryProbe>(with_outer);
    auto enclosing = make<Project>(Exprs{hidden}, source());
    check(!SubExprUtils::contains_outer(*hidden) && !SubExprUtils::has_outer_references(*enclosing) &&
        SubExprUtils::strip_outer_references(*enclosing) == enclosing, "outer-reference utilities do not enter embedded plans");
    auto exposed = make<SubqueryProbe>(local, Exprs{outer});
    auto exposed_plan = make<Project>(Exprs{exposed}, source());
    check(SubExprUtils::has_outer_references(*exposed_plan) &&
        !SubExprUtils::has_outer_references(*SubExprUtils::strip_outer_references(*exposed_plan)),
        "subquery outerAttrs remain ordinary expressions for stripping");
}
} // namespace

TEST(CatalystAnalysisHelper, ResolveAndAnalyzedContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { resolve_and_analyzed_contracts(); });
}

TEST(CatalystAnalysisHelper, ContextAndTransformContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { context_and_transform_contracts(); });
}

TEST(CatalystAnalysisHelper, MetadataPruningContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { metadata_pruning_contracts(); });
}

TEST(CatalystAnalysisHelper, OutputAndSubqueryContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { output_and_subquery_contracts(); });
}

TEST(CatalystAnalysisHelper, SubqueryScopeContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { subquery_scope_contracts(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
