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
#include "cspark/catalyst/expressions/grouping.hpp"
#include "cspark/catalyst/expressions/arithmetic.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/analysis/unresolved_ordinal.hpp"
#include "cspark/catalyst/analysis/substitute_unresolved_ordinals.hpp"
#include "cspark/catalyst/analysis/resolve_ordinal_in_order_by_and_group_by.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
using Groups = BaseGroupingSets::Groups;
using Children = Expression::Children;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class E, class F> void rejects(F action) { try { action(); } catch (const E &) { return; } throw std::runtime_error("expected rejection"); }
auto attr(const std::string &name) { return std::make_shared<AttributeReference>(name, duckdb::LogicalType::INTEGER); }
auto integer(int32_t n) { return std::make_shared<Literal>(duckdb::Value::INTEGER(n)); }
void sets_and_order() {
    auto a = attr("a"), b = attr("b"), c = attr("c");
    check(BaseGroupingSets::compute_grouping_set_indexes(Groups{{a},{a,b},{},{b,a}}) == BaseGroupingSets::Indexes{{0},{1,2},{},{3,4}}, "group indexes are zero-based flat positions, retaining empty and repeated entries");
    auto cube = std::make_shared<Cube>(Groups{{a,b},{c}});
    check(cube->grouping_sets() == Groups{{a,b},{c}} && cube->children() == Children{a,b,c}, "tuple grouping fields flatten and indexes reconstruct original tuples");
    check(cube->selected_group_by_exprs() == Groups{{a,b,c},{a,b},{c},{}}, "cube excludes or includes complete grouping tuples in source recursive order");
    auto rollup = std::make_shared<Rollup>(Groups{{a},{b},{c}});
    check(rollup->selected_group_by_exprs() == Groups{{a,b,c},{a,b},{a},{}}, "rollup prefixes from complete groups through empty group");
    check(BaseGroupingSets::cube_exprs({}) == Groups{{}} && BaseGroupingSets::rollup_exprs({}) == Groups{{}}, "empty cube/rollup produces one empty group");
    auto empty = std::make_shared<GroupingSets>(Groups{});
    auto one_empty = std::make_shared<GroupingSets>(Groups{{}});
    check(empty->selected_group_by_exprs().empty() && one_empty->selected_group_by_exprs() == Groups{{}}, "no grouping sets differs from one empty grouping set");
    check(!cube->resolved() && cube->children_resolved() && !cube->foldable() && cube->nullable() &&
        cube->tree_pattern_bits().contains_pattern(TreePattern::GROUPING_ANALYTICS), "grouping descriptors remain unresolved and unevaluable even with resolved children");
    rejects<std::logic_error>([&] { cube->data_type(); });
    auto renamed = a->with_name("renamed");
    check(!a->fast_equals(*renamed) && a->semantic_equals(*renamed), "fixture distinguishes structural and semantic equality");
    auto sets = std::make_shared<GroupingSets>(Groups{{renamed,a},{b}}, Children{c,a});
    check(sets->group_by_exprs() == Children{c,a,b}, "group keys deduplicate semantically and preserve user-first default order");
    auto pending = std::make_shared<Rollup>(Groups{{std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"pending"})}});
    rejects<std::logic_error>([&] { pending->group_by_exprs(); });
    check(!GroupingAnalytics::unapply({pending}) && !GroupingAnalytics::unapply({a,b}), "extractor waits for grouping children and requires a grouping descriptor");
    rejects<std::out_of_range>([&] { std::make_shared<Cube>(BaseGroupingSets::Indexes{{1}}, Children{a}); });
}
void copying_and_legacy() {
    auto a = attr("a"), b = attr("b"), c = attr("c"), d = attr("d");
    for (bool legacy : {false,true}) {
        auto sets = std::make_shared<GroupingSets>(Groups{{a,b},{}}, Children{c}, legacy);
        check(sets->children() == (legacy ? Children{a,b,c} : Children{c,a,b}), "captured legacy option chooses flat/user children order");
        check(sets->group_by_exprs() == (legacy ? Children{a,b,c} : Children{c,a,b}), "group-key order follows effective children layout");
        const TreeNodeTag<int> tag{"grouping_fixture"}; sets->set_tag_value(tag, 7);
        Children replacements = legacy ? Children{a->clone(), d, c->clone()} : Children{d,a,b};
        auto rewritten = std::dynamic_pointer_cast<const GroupingSets>(sets->with_new_children(replacements));
        check(rewritten && rewritten->grouping_set_indexes() == sets->grouping_set_indexes() && rewritten->legacy_appended_user_group_by() == legacy &&
            rewritten->get_tag_value(tag) == 7, "copy retains indexes, captured setting and tree tags");
        if (legacy) check(rewritten->flat_grouping_sets() == Children{a,d} && rewritten->user_given_group_by_exprs() == Children{c}, "legacy product field order and unchanged original child identity");
        else check(rewritten->flat_grouping_sets() == Children{a,b} && rewritten->user_given_group_by_exprs() == Children{d}, "default child split starts with user group expressions");
        auto cloned = sets->clone();
        check(cloned->fast_equals(*sets) && cloned->hash_code() == sets->hash_code(), "structural clone/hash preserves all grouping fields");
    }
    auto cube = std::make_shared<Cube>(BaseGroupingSets::Indexes{{0},{1}}, Children{a,b});
    auto alternate = std::make_shared<Cube>(BaseGroupingSets::Indexes{{1},{0}}, Children{a,b});
    check(!cube->fast_equals(*alternate), "group indexes are non-child structural parameters");
}
void products() {
    auto a=attr("a"),b=attr("b"),c=attr("c"),d=attr("d");
    auto rollup=std::make_shared<Rollup>(Groups{{a},{b}});
    auto sets=std::make_shared<GroupingSets>(Groups{{d},{}});
    auto result=GroupingAnalytics::unapply({rollup,c,sets});
    check(result && result->selected_group_by_exprs == Groups{{a,b,c,d},{a,b,c},{a,c,d},{a,c},{c,d},{c}} &&
        result->group_by_exprs == Children{a,b,c,d}, "mixed grouping analytics Cartesian product follows source left/right order");
    auto empty=GroupingAnalytics::unapply({std::make_shared<GroupingSets>(Groups{}, Children{a}),b});
    check(empty && empty->selected_group_by_exprs.empty() && empty->group_by_exprs == Children{a,b}, "empty selected groups retain grouping keys but no expansion alternatives");
}
void ordinals() {
    auto a=attr("a"),b=attr("b");
    auto data=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    Origin origin; origin.line=19;
    auto first=CurrentOrigin::with_origin(origin,[&] { return integer(1); });
    auto cube=std::make_shared<Cube>(Groups{{first},{integer(2)}});
    auto input=std::make_shared<Aggregate>(Children{cube}, Aggregate::AggregateList{a,b}, data);
    SubstituteUnresolvedOrdinals substitute; ResolveOrdinalInOrderByAndGroupBy resolve;
    auto marked=std::dynamic_pointer_cast<const Aggregate>(substitute.apply(input));
    auto descriptor=std::dynamic_pointer_cast<const Cube>(marked->grouping_expressions()[0]);
    check(std::dynamic_pointer_cast<const UnresolvedOrdinal>(descriptor->children()[0])->origin().line == 19, "ordinal substitution preserves literal origin within grouping descriptor");
    auto output=std::dynamic_pointer_cast<const Aggregate>(resolve.apply(marked));
    auto bound=std::dynamic_pointer_cast<const Cube>(output->grouping_expressions()[0]);
    check(bound->grouping_sets() == Groups{{a},{b}} && bound->children_resolved() && !output->resolved(), "real ordinal consumer binds children but never declares grouping analysis complete");
    check(GroupingAnalytics::unapply(output->grouping_expressions())->selected_group_by_exprs == Groups{{a,b},{a},{b},{}}, "ordinal resolution feeds permanent grouping extractor");
    auto sum=std::make_shared<Add>(integer(1),integer(2));
    auto nested=std::make_shared<Aggregate>(Children{std::make_shared<Cube>(Groups{{sum},{integer(1)}})}, Aggregate::AggregateList{a,b},data);
    auto nested_result=std::dynamic_pointer_cast<const Aggregate>(substitute.apply(nested));
    check(std::dynamic_pointer_cast<const Cube>(nested_result->grouping_expressions()[0])->children()[0] == sum, "grouping substitution never enters ordinary arithmetic");
    auto selected=std::make_shared<Alias>(integer(100),"literal");
    LogicalPlan::Ptr repeat=std::make_shared<Aggregate>(Children{std::make_shared<Rollup>(Groups{{integer(1)}})}, Aggregate::AggregateList{selected},data);
    for(int i=0;i<2;++i) repeat=resolve.apply(substitute.apply(repeat));
    auto repeated=std::dynamic_pointer_cast<const Rollup>(std::dynamic_pointer_cast<const Aggregate>(repeat)->grouping_expressions()[0]);
    check(IntegerLiteral::unapply(*repeated->children()[0]) == 1, "INTEGER group ordinal stability preserved inside grouping sets");
    auto invalid=std::make_shared<Aggregate>(Children{std::make_shared<Cube>(Groups{{integer(3)}})}, Aggregate::AggregateList{a,b},data);
    try { resolve.apply(substitute.apply(invalid)); } catch(const AnalysisException &e) {
        check(e.condition == "GROUP_BY_POS_OUT_OF_RANGE" && e.parameters.at("size") == "2", "grouping ordinal range error unchanged"); return;
    }
    throw std::runtime_error("expected grouping ordinal range error");
}
} // namespace
int main() {
    try { sets_and_order(); copying_and_legacy(); products(); ordinals(); }
    catch(const std::exception &e) { std::cerr<<e.what()<<'\n'; return 1; }
    return 0;
}
