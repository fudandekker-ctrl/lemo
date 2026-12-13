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
#include "lemo/catalyst/expressions/grouping.hpp"
#include "lemo/catalyst/expressions/arithmetic.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/analysis/unresolved_ordinal.hpp"
#include "lemo/catalyst/analysis/substitute_unresolved_ordinals.hpp"
#include "lemo/catalyst/analysis/resolve_ordinal_in_order_by_and_group_by.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include "../../../../tests/planning_fixture.hpp"
namespace {
using namespace lemo::catalyst;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Groups = BaseGroupingSets::Groups;
using Children = Expression::Children;
template<class Range> Children snapshot(const Range &range) { return {range.begin(), range.end()}; }
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class E, class F> void rejects(F action) { try { action(); } catch (const E &) { return; } throw std::runtime_error("expected rejection"); }
auto attr(const std::string &name) { return planning_node<AttributeReference>(name, duckdb::LogicalType::INTEGER); }
auto integer(int32_t n) { return planning_node<Literal>(duckdb::Value::INTEGER(n)); }
void sets_and_order() {
    auto a = attr("a"), b = attr("b"), c = attr("c");
    check(BaseGroupingSets::compute_grouping_set_indexes(Groups{{a},{a,b},{},{b,a}}) == BaseGroupingSets::Indexes{{0},{1,2},{},{3,4}}, "group indexes are zero-based flat positions, retaining empty and repeated entries");
    auto cube = planning_node<Cube>(Groups{{a,b},{c}});
    check(cube->grouping_sets() == Groups{{a,b},{c}} && snapshot(cube->children()) == Children{a,b,c}, "tuple grouping fields flatten and indexes reconstruct original tuples");
    check(cube->selected_group_by_exprs() == Groups{{a,b,c},{a,b},{c},{}}, "cube excludes or includes complete grouping tuples in source recursive order");
    auto rollup = planning_node<Rollup>(Groups{{a},{b},{c}});
    check(rollup->selected_group_by_exprs() == Groups{{a,b,c},{a,b},{a},{}}, "rollup prefixes from complete groups through empty group");
    check(BaseGroupingSets::cube_exprs({}) == Groups{{}} && BaseGroupingSets::rollup_exprs({}) == Groups{{}}, "empty cube/rollup produces one empty group");
    auto empty = planning_node<GroupingSets>(Groups{});
    auto one_empty = planning_node<GroupingSets>(Groups{{}});
    check(empty->selected_group_by_exprs().empty() && one_empty->selected_group_by_exprs() == Groups{{}}, "no grouping sets differs from one empty grouping set");
    check(!cube->resolved() && cube->children_resolved() && !cube->foldable() && cube->nullable() &&
        cube->tree_pattern_bits().contains_pattern(TreePattern::GROUPING_ANALYTICS), "grouping descriptors remain unresolved and unevaluable even with resolved children");
    rejects<std::logic_error>([&] { cube->data_type(); });
    auto renamed = a->with_name("renamed");
    check(!a->fast_equals(*renamed) && a->semantic_equals(*renamed), "fixture distinguishes structural and semantic equality");
    auto sets = planning_node<GroupingSets>(Groups{{renamed,a},{b}}, Children{c,a});
    check(sets->group_by_exprs() == Children{c,a,b}, "group keys deduplicate semantically and preserve user-first default order");
    auto pending = planning_node<Rollup>(Groups{{planning_node<UnresolvedAttribute>(std::vector<std::string>{"pending"})}});
    rejects<std::logic_error>([&] { pending->group_by_exprs(); });
    check(!GroupingAnalytics::unapply({pending}) && !GroupingAnalytics::unapply({a,b}), "extractor waits for grouping children and requires a grouping descriptor");
    rejects<std::out_of_range>([&] { planning_node<Cube>(BaseGroupingSets::Indexes{{1}}, Children{a}); });
}
void copying_and_legacy() {
    auto a = attr("a"), b = attr("b"), c = attr("c"), d = attr("d");
    for (bool legacy : {false,true}) {
        auto sets = planning_node<GroupingSets>(Groups{{a,b},{}}, Children{c}, legacy);
        check(snapshot(sets->children()) == (legacy ? Children{a,b,c} : Children{c,a,b}), "captured legacy option chooses flat/user children order");
        check(sets->group_by_exprs() == (legacy ? Children{a,b,c} : Children{c,a,b}), "group-key order follows effective children layout");
        const TreeNodeTag<int> tag{"grouping_fixture"}; sets->set_tag_value(tag, 7);
        Children replacements = legacy ? Children{a->clone(), d, c->clone()} : Children{d,a,b};
        auto rewritten = planning_cast<const GroupingSets>(sets->with_new_children(replacements));
        check(rewritten && rewritten->grouping_set_indexes() == sets->grouping_set_indexes() && rewritten->legacy_appended_user_group_by() == legacy &&
            rewritten->get_tag_value(tag) == 7, "copy retains indexes, captured setting and tree tags");
        if (legacy) check(snapshot(rewritten->flat_grouping_sets()) == Children{a,d} && snapshot(rewritten->user_given_group_by_exprs()) == Children{c}, "legacy product field order and unchanged original child identity");
        else check(snapshot(rewritten->flat_grouping_sets()) == Children{a,b} && snapshot(rewritten->user_given_group_by_exprs()) == Children{d}, "default child split starts with user group expressions");
        auto cloned = sets->clone();
        check(cloned->fast_equals(*sets) && cloned->hash_code() == sets->hash_code(), "structural clone/hash preserves all grouping fields");
    }
    auto cube = planning_node<Cube>(BaseGroupingSets::Indexes{{0},{1}}, Children{a,b});
    auto alternate = planning_node<Cube>(BaseGroupingSets::Indexes{{1},{0}}, Children{a,b});
    check(!cube->fast_equals(*alternate), "group indexes are non-child structural parameters");
}
void products() {
    auto a=attr("a"),b=attr("b"),c=attr("c"),d=attr("d");
    auto rollup=planning_node<Rollup>(Groups{{a},{b}});
    auto sets=planning_node<GroupingSets>(Groups{{d},{}});
    auto result=GroupingAnalytics::unapply({rollup,c,sets});
    check(result && result->selected_group_by_exprs == Groups{{a,b,c,d},{a,b,c},{a,c,d},{a,c},{c,d},{c}} &&
        result->group_by_exprs == Children{a,b,c,d}, "mixed grouping analytics Cartesian product follows source left/right order");
    auto empty=GroupingAnalytics::unapply({planning_node<GroupingSets>(Groups{}, Children{a}),b});
    check(empty && empty->selected_group_by_exprs.empty() && empty->group_by_exprs == Children{a,b}, "empty selected groups retain grouping keys but no expansion alternatives");
}
void ordinals() {
    auto a=attr("a"),b=attr("b");
    auto data=planning_node<LocalRelation>(LogicalPlan::Attributes{a,b});
    Origin origin; origin.line=19;
    auto first=CurrentOrigin::with_origin(origin,[&] { return integer(1); });
    auto cube=planning_node<Cube>(Groups{{first},{integer(2)}});
    auto input=planning_node<Aggregate>(Children{cube}, Aggregate::AggregateList{a,b}, data);
    auto substitute = planning_node<SubstituteUnresolvedOrdinals>(); auto resolve = planning_node<ResolveOrdinalInOrderByAndGroupBy>();
    auto marked=planning_cast<const Aggregate>(substitute->apply(input));
    auto descriptor=planning_cast<const Cube>(marked->grouping_expressions().at(0));
    check(planning_cast<const UnresolvedOrdinal>(snapshot(descriptor->children()).at(0))->origin().line == 19, "ordinal substitution preserves literal origin within grouping descriptor");
    auto output=planning_cast<const Aggregate>(resolve->apply(marked));
    auto bound=planning_cast<const Cube>(output->grouping_expressions().at(0));
    check(bound->grouping_sets() == Groups{{a},{b}} && bound->children_resolved() && !output->resolved(), "real ordinal consumer binds children but never declares grouping analysis complete");
    check(GroupingAnalytics::unapply(snapshot(output->grouping_expressions())).value().selected_group_by_exprs == Groups{{a,b},{a},{b},{}}, "ordinal resolution feeds permanent grouping extractor");
    auto sum=planning_node<Add>(integer(1),integer(2));
    auto nested=planning_node<Aggregate>(Children{planning_node<Cube>(Groups{{sum},{integer(1)}})}, Aggregate::AggregateList{a,b},data);
    auto nested_result=planning_cast<const Aggregate>(substitute->apply(nested));
    check(planning_cast<const Cube>(nested_result->grouping_expressions().at(0))->children()[0] == sum, "grouping substitution never enters ordinary arithmetic");
    auto selected=planning_node<Alias>(integer(100),"literal");
    LogicalPlan::Ptr repeat=planning_node<Aggregate>(Children{planning_node<Rollup>(Groups{{integer(1)}})}, Aggregate::AggregateList{selected},data);
    for(int i=0;i<2;++i) repeat=resolve->apply(substitute->apply(repeat));
    auto repeated=planning_cast<const Rollup>(planning_cast<const Aggregate>(repeat)->grouping_expressions().at(0));
    check(IntegerLiteral::unapply(*snapshot(repeated->children()).at(0)) == 1, "INTEGER group ordinal stability preserved inside grouping sets");
    auto invalid=planning_node<Aggregate>(Children{planning_node<Cube>(Groups{{integer(3)}})}, Aggregate::AggregateList{a,b},data);
    try { resolve->apply(substitute->apply(invalid)); } catch(const AnalysisException &e) {
        check(e.condition == "GROUP_BY_POS_OUT_OF_RANGE" && e.parameters.at("size") == "2", "grouping ordinal range error unchanged"); return;
    }
    throw std::runtime_error("expected grouping ordinal range error");
}
} // namespace

TEST(CatalystGrouping, SetsAndOrder) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { sets_and_order(); });
    host.close();
}

TEST(CatalystGrouping, CopyingAndLegacy) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { copying_and_legacy(); });
    host.close();
}

TEST(CatalystGrouping, Products) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { products(); });
    host.close();
}

TEST(CatalystGrouping, Ordinals) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { ordinals(); });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
