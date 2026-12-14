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
#include "lemo/catalyst/analysis/cte_substitution.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/optimizer/inline_cte.hpp"
#include "lemo/catalyst/plans/logical/command.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <type_traits>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using Plan = LogicalPlan::Ptr;
void check(bool v, const char *message) { if (!v) throw std::runtime_error(message); }
auto table(std::string name) { return make<UnresolvedRelation>(std::vector<std::string>{std::move(name)}); }
auto value(int n) {
    return make<Project>(Project::ProjectList{make<Alias>(
        make<Literal>(duckdb::Value::INTEGER(n)), "x")}, make<OneRowRelation>());
}
auto with(Plan body, std::vector<std::pair<std::string, Plan>> definitions, bool recursive = false) {
    UnresolvedWith::Relations relations;
    for (const auto &[name, child] : definitions) relations.emplace_back(name, make<SubqueryAlias>(name, child));
    return make<UnresolvedWith>(std::move(body), std::move(relations), recursive);
}
std::vector<PlanningBorrow<const CTERelationRef>> refs(const Plan &p) {
    std::vector<PlanningBorrow<const CTERelationRef>> result;
    p->foreach_with_subqueries([&](const Plan &node) {
        if (auto ref = cast<const CTERelationRef>(node)) result.push_back(ref);
    });
    return result;
}
PlanningBorrow<const WithCTE> grouped(const Plan &p) {
    auto result = cast<const WithCTE>(p); check(bool(result), "expected WithCTE"); return result;
}
Plan legacy_fixed_point(Plan plan) {
    CTESubstitutionSettings settings; settings.precedence_policy = LegacyBehaviorPolicy::LEGACY;
    auto rule=make<CTESubstitution>(settings);
    for (int i = 0; i != 10; ++i) {
        auto next = rule->apply(plan);
        if (next->fast_equals(*plan)) return next;
        plan = next;
    }
    throw std::runtime_error("legacy substitution did not converge");
}
void order_visibility_and_identity() {
    auto rule=make<CTESubstitution>();
    auto untouched = value(1); check(rule->apply(untouched) == untouched, "no UNRESOLVED_WITH returns original");
    auto input = with(table("c"), {{"a", value(1)}, {"b", table("a")}, {"c", table("b")}, {"unused", value(9)}});
    auto result = grouped(rule->apply(input)); auto defs = result->cte_defs();
    check(defs.size() == 4 && refs(defs[1]).at(0)->cte_id() == defs[0]->id() &&
          refs(defs[2]).at(0)->cte_id() == defs[1]->id() && refs(result->plan()).at(0)->cte_id() == defs[2]->id(),
          "definitions remain dependency ordered and unused definitions retained");
    auto alias = cast<const SubqueryAlias>(result->plan());
    check(alias && alias->alias() == "c" && !input->analyzed() && !result->analyzed(), "reference alias retained for hints, rule does not accept analysis");
    check(!refs(defs[1]).at(0)->recursive(), "ordinary references not recursive");
    auto qualified = make<UnresolvedRelation>(std::vector<std::string>{"ns", "a"});
    auto q = grouped(rule->apply(with(qualified, {{"a", value(1)}})));
    check(q->plan() == qualified, "multipart table names do not bind as CTE");
    auto forward = grouped(rule->apply(with(table("a"), {{"a", table("b")}, {"b", value(2)}})));
    check(forward->cte_defs().at(0)->child()->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_RELATION), "forward reference left for relation resolution, never bound to later def");
    auto isolation = rule->apply(make<Union>(LogicalPlan::Children{with(table("a"), {{"a", value(1)}}), table("a")}));
    auto union_plan = cast<const Union>(isolation);
    check(union_plan && dynamic_cast<const WithCTE *>([&] { const auto local = union_plan->children()[0]; return local ? &*local : nullptr; }()) &&
          dynamic_cast<const UnresolvedRelation *>([&] { const auto local = union_plan->children()[1]; return local ? &*local : nullptr; }()), "CTE names do not escape sibling query scope");
    auto inlined = make<InlineCTE>(true, false)->apply(rule->apply(with(table("a"), {{"a", value(1)}})));
    check(refs(inlined).empty() && !inlined->tree_pattern_bits().contains_pattern(TreePattern::CTE), "real InlineCTE consumes substitution output for resolved definition");
}
void grouping_and_precedence() {
    auto rule=make<CTESubstitution>();
    auto nested = with(table("b"), {{"a", value(1)}, {"b", with(table("a"), {{"a", value(2)}})}});
    auto result = grouped(rule->apply(nested)); auto defs = result->cte_defs();
    check(defs.size() == 3 && refs(defs[2]).at(0)->cte_id() == defs[1]->id(), "inner definition shadows earlier outer definition");
    auto legacy = legacy_fixed_point(nested);
    check(!legacy->tree_pattern_bits().contains_pattern(TreePattern::CTE) && !legacy->tree_pattern_bits().contains_pattern(TreePattern::UNRESOLVED_WITH) && refs(legacy).empty(),
          "legacy path inlines and converges instead of gathering WithCTE");
    std::vector<int32_t> values;
    legacy->foreach([&](const Plan &p) {
        for (const auto &e : p->expressions()) e->foreach([&](const Expression::Ptr &x) {
            if (auto literal = dynamic_cast<const Literal *>([&] { const auto local = x; return local ? &*local : nullptr; }())) values.push_back(literal->value().GetValue<int32_t>());
        });
    });
    check(values == std::vector<int32_t>{1}, "legacy outer definition wins nested conflict");
    CTESubstitutionSettings exception; exception.precedence_policy = LegacyBehaviorPolicy::EXCEPTION;
    try { make<CTESubstitution>(exception)->apply(nested); throw std::runtime_error("nested conflict accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "AMBIGUOUS_ALIAS_IN_NESTED_CTE" && e.sql_state == "42KD0" &&
        e.parameters.at("name") == "`a`" && e.parameters.at("config") == "\"spark.sql.legacy.ctePrecedencePolicy\"" &&
        e.parameters.at("docroot") == "https://spark.apache.org/docs/latest", "source ambiguous alias condition"); }
    auto from = with(make<SubqueryAlias>("from", with(table("a"), {{"a", value(2)}})), {{"a", value(1)}});
    check(bool(make<CTESubstitution>(exception)->apply(from)), "EXCEPTION permits nested FROM scope as source startOfQuery false");
    auto both = make<Union>(LogicalPlan::Children{with(table("a"), {{"a", value(1)}}), with(table("b"), {{"b", value(2)}})});
    auto placed = cast<const SubqueryAlias>(rule->apply(make<SubqueryAlias>("root", both)));
    check(placed && grouped(placed->child())->cte_defs().size() == 2 &&
          dynamic_cast<const Union *>(&*grouped(placed->child())->plan()), "WithCTE gathers at first common parent below outer operator");
}
template<bool Preserve> class CommandFixture final : public std::conditional_t<Preserve, CTEInChildren<UnaryCommand>, UnaryCommand> {
    using Base = std::conditional_t<Preserve, CTEInChildren<UnaryCommand>, UnaryCommand>;
public:
private:
    struct GCArgs { typename Base::PreparedOrigin origin; typename UnaryLike<Command>::PreparedChildren children; std::tuple<> fields; };
    friend struct NodeFactory<CommandFixture<Preserve>>;
    static GCArgs prepare(PlanningOwnerAccess &access,Plan child) {return {Base::capture_origin(),UnaryLike<Command>::prepare_children(access,{std::move(child)}),{}};}
public:
    CommandFixture(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Base(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Base::Trace(v);fields_.Trace(v);}
    std::string node_name() const override { return Preserve ? "CTECommandFixture" : "InlineCommandFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    typename LogicalPlan::JsonFields json_fields() const override { return {}; }
protected:
    typename LogicalPlan::Expressions expression_arguments() const override { return {}; }
    Plan copy_with_children(typename LogicalPlan::Children children) const override { return make<CommandFixture>(children.at(0)); }
    Plan copy_with_expressions(typename LogicalPlan::Expressions) const override { return make<CommandFixture>(this->child()); }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
private:PlanningFields<>fields_;
};
void commands_and_recursion() {
    auto rule=make<CTESubstitution>();
    auto preserved = rule->apply(with(make<CommandFixture<true>>(table("a")), {{"a", value(1)}}));
    auto command = cast<const CommandFixture<true>>(preserved);
    check(command && dynamic_cast<const WithCTE *>([&] { const auto local = command->child(); return local ? &*local : nullptr; }()), "CTEInChildren keeps command root and definitions in child");
    auto forced = rule->apply(with(make<CommandFixture<false>>(table("a")), {{"a", value(1)}}));
    check(!forced->tree_pattern_bits().contains_pattern(TreePattern::CTE), "non-CTEInChildren command forces inline");
    auto command_in_def = rule->apply(with(table("a"), {{"a", make<CommandFixture<false>>(value(1))}}));
    check(!command_in_def->tree_pattern_bits().contains_pattern(TreePattern::CTE), "SPARK-51625 command within definition also forces inline");
    CTESubstitutionSettings settings; settings.legacy_inline_cte_in_commands = true;
    check(!make<CTESubstitution>(settings)->apply(with(make<CommandFixture<true>>(table("a")), {{"a", value(1)}}))->tree_pattern_bits().contains_pattern(TreePattern::CTE),
          "legacy command configuration forces inline even CTEInChildren");
    auto multi = rule->apply(with(make<Union>(LogicalPlan::Children{
        make<CommandFixture<true>>(table("a")), make<CommandFixture<true>>(table("a"))}), {{"a", value(1)}}));
    check(!multi->tree_pattern_bits().contains_pattern(TreePattern::CTE), "multiple commands force inline independently of marker");
    auto recursive = grouped(rule->apply(with(table("r"), {{"r", table("r")}}, true)));
    auto defs = recursive->cte_defs(); auto self = refs(defs.at(0));
    check(self.size() == 1 && self[0]->recursive() && self[0]->cte_id() == defs[0]->id() &&
          !refs(recursive->plan()).at(0)->recursive(), "self reference has definition identity and recursive marker; external reference ordinary");
    settings.precedence_policy = LegacyBehaviorPolicy::LEGACY;
    try { make<CTESubstitution>(settings)->apply(with(table("r"), {{"r", table("r")}}, true)); throw std::runtime_error("recursive legacy accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "RECURSIVE_CTE_IN_LEGACY_MODE", "legacy recursive error identity"); }
    try { rule->apply(with(make<CommandFixture<false>>(table("r")), {{"r", table("r")}}, true)); throw std::runtime_error("forced recursive accepted"); }
    catch (const AnalysisException &e) { check(e.condition == "RECURSIVE_CTE_WHEN_INLINING_IS_FORCED", "forced recursive error identity"); }
}
void expression_subqueries() {
    auto rule=make<CTESubstitution>();
    auto scalar = make<ScalarSubquery>(with(table("a"), {{"a", value(2)}}));
    auto outer = with(make<Project>(Project::ProjectList{make<Alias>(scalar, "x")}, make<OneRowRelation>()), {{"a", value(1)}});
    auto result = grouped(rule->apply(outer)); auto subqueries = result->plan()->subqueries();
    check(subqueries.size() == 1, "exactly one expression subquery");
    const auto inner_refs = refs(subqueries.at(0));
    check(!inner_refs.empty() && grouped(subqueries.at(0))->cte_defs().size() == 1 &&
          inner_refs.back()->cte_id() != result->cte_defs().at(0)->id(), "subquery owns separate WithCTE and inner name wins");
    auto inherited = make<ScalarSubquery>(table("a"));
    auto inherited_result = grouped(rule->apply(with(make<Project>(Project::ProjectList{make<Alias>(inherited, "x")},
        make<OneRowRelation>()), {{"a", value(1)}})));
    check(refs(inherited_result->plan()).at(0)->cte_id() == inherited_result->cte_defs().at(0)->id(), "outer CTE remains visible in expression subquery");
}
} // namespace

TEST(CatalystCteSubstitution, OrderVisibilityAndIdentity) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { order_visibility_and_identity(); });
}

TEST(CatalystCteSubstitution, GroupingAndPrecedence) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { grouping_and_precedence(); });
}

TEST(CatalystCteSubstitution, CommandsAndRecursion) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { commands_and_recursion(); });
}

TEST(CatalystCteSubstitution, ConfiguredResolverControlsReferenceMatchingAndNestedConflicts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) {
        const auto input = with(table("MiXeD"), {{"mixed", value(1)}});
        const auto insensitive = grouped(make<CTESubstitution>()->apply(input));
        ASSERT_EQ(refs(insensitive->plan()).size(), 1U);
        EXPECT_EQ(refs(insensitive->plan())[0]->cte_id(), insensitive->cte_defs()[0]->id());
        const auto name_alias = cast<const SubqueryAlias>(insensitive->plan());
        ASSERT_TRUE(name_alias);
        EXPECT_EQ(name_alias->alias(), "MiXeD");
        CTESubstitutionSettings exact;
        exact.resolver = closure<CTESubstitutionSettings::Resolver>(std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &, const std::string &left, const std::string &right) {
                return left == right;
            });
        const auto sensitive = grouped(make<CTESubstitution>(exact)->apply(input));
        EXPECT_TRUE(refs(sensitive->plan()).empty());
        EXPECT_TRUE(cast<const UnresolvedRelation>(sensitive->plan()));
        EXPECT_FALSE(input->analyzed());
        const auto nested = with(table("inner"), {
            {"mixed", value(1)}, {"inner", with(table("MIXED"), {{"MIXED", value(2)}})}});
        CTESubstitutionSettings insensitive_conflict;
        insensitive_conflict.precedence_policy = LegacyBehaviorPolicy::EXCEPTION;
        try {
            (void)make<CTESubstitution>(insensitive_conflict)->apply(nested);
            FAIL() << "expected resolver-based nested CTE conflict";
        } catch (const AnalysisException &error) {
            EXPECT_EQ(error.condition, "AMBIGUOUS_ALIAS_IN_NESTED_CTE");
            EXPECT_EQ(error.sql_state, "42KD0");
        }
        exact.precedence_policy = LegacyBehaviorPolicy::EXCEPTION;
        const auto distinct_names = grouped(make<CTESubstitution>(exact)->apply(nested));
        ASSERT_EQ(distinct_names->cte_defs().size(), 3U);
        EXPECT_EQ(refs(distinct_names->cte_defs()[2])[0]->cte_id(), distinct_names->cte_defs()[1]->id());
    });
}

TEST(CatalystCteSubstitution, ExpressionSubqueries) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { expression_subqueries(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
