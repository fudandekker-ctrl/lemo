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
#include "lemo/catalyst/expressions/virtual_column.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
#include <limits>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U> auto cast(const U &value) {auto access=CurrentAccess::get();return access.template cast<T>(value);}
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class E, class F> void rejects(F action) { try { action(); } catch (const E &) { return; } throw std::runtime_error("expected rejection"); }
auto attribute(const std::string &name, duckdb::LogicalType type = duckdb::LogicalType::INTEGER) {
    return make<AttributeReference>(name, type, false);
}
auto literal(const Expression::Ptr &e) { const auto l = cast<const Literal>(e); check(bool(l), "expected Literal"); return l; }
void symbols_and_rejection() {
    auto a=attribute("a"), b=attribute("b");
    auto grouping=make<Grouping>(a);
    auto gid=make<GroupingID>(Expression::Children{a});
    const auto symbol=VirtualColumn::grouping_id_attribute();
    check(std::string(VirtualColumn::grouping_id_name)=="spark_grouping_id" && std::string(VirtualColumn::hive_grouping_id_name)=="grouping__id" &&
        !symbol->resolved() && symbol==VirtualColumn::grouping_id_attribute(), "shared unresolved virtual symbol has fixed source names");
    for (const Expression::Ptr &e : Expression::Children{grouping,gid}) {
        const auto refs=e->references();
        check(e->resolved() && !e->foldable() && !e->nullable() && refs.size()==1 && refs.iterator()[0]->fast_equals(*symbol) &&
            e->tree_pattern_bits().contains_pattern(TreePattern::GROUPING_ANALYTICS), "grouping marker uses only virtual gid references, never ordinary argument references");
    }
    check(grouping->data_type()==duckdb::LogicalType::BIGINT && gid->data_type()==duckdb::LogicalType::BIGINT &&
        gid->pretty_name()=="grouping_id", "native grouping result type snapshots");
    const auto changed=cast<const GroupingID>(gid->with_new_children({b}));
    check(changed->data_type()==duckdb::LogicalType::BIGINT && changed->children()[0]==b && !gid->fast_equals(*changed) &&
        gid->clone()->fast_equals(*gid) && gid->clone()->hash_code()==gid->hash_code(), "grouping_id BIGINT type and arguments survive copy/hash");
    duckdb::DuckDB database(nullptr); duckdb::Connection connection(database);
    lemo::CatalystExpressionCompiler compiler(connection, AttributeSeq(LogicalPlan::Attributes{a}));
    for (const Expression::Ptr &e : Expression::Children{grouping,gid,make<Cube>(BaseGroupingSets::Groups{{a}})})
        rejects<std::invalid_argument>([&] { compiler.compile(e); });
    check(!make<Cube>(BaseGroupingSets::Groups{{a}})->resolved(), "collection placeholder remains unresolved while function markers await replacement");
}
struct Fixture {
    PlanningBorrow<const AttributeReference> a=attribute("a"), b=attribute("b");
    PlanningBorrow<const LocalRelation> data=make<LocalRelation>(LogicalPlan::Attributes{a,b});
    PlanningBorrow<const Alias> aa=make<Alias>(a,"a"), bb=make<Alias>(b,"b");
    LogicalPlan::Attributes attrs{aa->to_attribute()->with_nullability(true),bb->to_attribute()->with_nullability(true)};
    AttributePtr gid=attribute(VirtualColumn::grouping_id_name, GroupingID::grouping_id_type());
    auto build(const std::vector<LogicalPlan::Attributes> &sets) {
        return Expand::from_grouping_sets(sets,{aa,bb},attrs,gid,data);
    }
};
void masks_and_identity() {
    Fixture f;
    const std::vector<LogicalPlan::Attributes> sets{f.attrs,{f.attrs[0]},{f.attrs[1]}, {}};
    auto expand=f.build(sets); const auto &projections=expand->projections();
    check(projections.size()==4 && expand->output().size()==5 && expand->resolved() && expand->missing_input().empty(), "factory creates closed typed Expand projection graph");
    const std::vector<int64_t> masks{0,1,2,3};
    for(size_t i=0;i<projections.size();++i) {
        check(projections.at(i).size()==5 && projections.at(i).at(0)==f.a && projections.at(i).at(1)==f.b &&
            literal(projections.at(i).at(4))->value().GetValue<int64_t>()==masks[i], "input columns preserved and high-to-low grouping bit masks match source");
    }
    check(projections.at(0).at(2)==f.attrs[0] && projections.at(0).at(3)==f.attrs[1] &&
        projections.at(1).at(2)==f.attrs[0] && literal(projections.at(1).at(3))->value().IsNull() &&
        literal(projections.at(1).at(3))->data_type()==duckdb::LogicalType::INTEGER, "absent keys become native typed NULL expressions");
    auto project=cast<const Project>(expand->child());
    check(project && project->child()==f.data && project->project_list().size()==4 && project->project_list()[2]==f.aa && project->project_list()[3]==f.bb,
        "factory appends original grouping Alias expressions under Expand");
    auto output=expand->output();
    check(output.at(0)==f.a && output.at(1)==f.b && output.at(2)->expr_id()!=f.attrs[0]->expr_id() && output.at(3)->expr_id()!=f.attrs[1]->expr_id() &&
        output.at(2)->nullable() && output.at(3)->nullable() && output.at(4)==f.gid, "expanded grouping output has fresh identities while child/gid identities remain");
    auto none=f.build({}); auto empty=f.build({LogicalPlan::Attributes{}});
    check(none->projections().empty() && empty->projections().size()==1 && literal(empty->projections().at(0).at(4))->value().GetValue<int64_t>()==3,
        "no selected sets differs from one empty selected set");
    rejects<std::out_of_range>([&] { f.build({LogicalPlan::Attributes{attribute("foreign")}}); });
}
void duplicates() {
    Fixture f;
    auto expand=f.build({f.attrs,{f.attrs[1],f.attrs[0]}});
    const auto output=expand->output();
    check(output.size()==6 && output.back()->name()=="_gen_grouping_pos" && output.back()->data_type()==duckdb::LogicalType::INTEGER && !output.back()->nullable(),
        "duplicate ExprId sets receive independent position output");
    check(literal(expand->projections().at(0).at(4))->value().GetValue<int64_t>()==0 && literal(expand->projections().at(1).at(4))->value().GetValue<int64_t>()==0 &&
        literal(expand->projections().at(0).at(5))->value().GetValue<int32_t>()==0 && literal(expand->projections().at(1).at(5))->value().GetValue<int32_t>()==1,
        "same gid remains unchanged while source set positions distinguish rows");
    check(f.build({{f.attrs[0]},{f.attrs[1]}})->output().size()==5, "distinct grouping sets do not gain a position column");
    auto empty=f.build({{}, {}});
    check(empty->output().size()==6 && empty->projections().size()==2, "duplicate empty grouping sets also retain multiplicity");
}
Expression::Ptr projection_tail(const PlanningBorrow<const Expand> &expand) {
    const auto values = expand->projections().at(0);
    check(!values.empty(), "Expand option contains a grouping mask");
    return values.back();
}
void widths() {
    for(size_t width : {size_t(33),size_t(64)}) {
        LogicalPlan::Attributes input,attrs; std::vector<PlanningBorrow<const Alias>> aliases;
        for(size_t i=0;i<width;++i) {
            auto a=attribute("a"+std::to_string(i)); input.push_back(a);
            auto alias=make<Alias>(a,a->name()); aliases.push_back(alias); attrs.push_back(alias->to_attribute()->with_nullability(true));
        }
        auto child=make<LocalRelation>(input);
        auto gid=attribute(VirtualColumn::grouping_id_name,GroupingID::grouping_id_type());
        auto expand=Expand::from_grouping_sets({LogicalPlan::Attributes{}},aliases,attrs,gid,child);
        auto mask=literal(projection_tail(expand));
        check(mask->data_type()==gid->data_type() && (width==64 ? mask->value().GetValue<int64_t>()==-1 : mask->value().GetValue<int64_t>()==((int64_t(1)<<33)-1)),
            "33/64 key masks retain BIGINT type without undefined C++ shifts");
        auto first=Expand::from_grouping_sets({LogicalPlan::Attributes{attrs.front()}},aliases,attrs,gid,child);
        auto last=Expand::from_grouping_sets({LogicalPlan::Attributes{attrs.back()}},aliases,attrs,gid,child);
        const int64_t first_expected=width==64 ? std::numeric_limits<int64_t>::max() : ((int64_t(1)<<32)-1);
        check(literal(projection_tail(first))->value().GetValue<int64_t>()==first_expected &&
            literal(projection_tail(last))->value().GetValue<int64_t>()==(width==64 ? -2 : ((int64_t(1)<<33)-2)),
            "first and last grouping keys clear highest and lowest bits in the BIGINT mask");
    }
    LogicalPlan::Attributes input,attrs; std::vector<PlanningBorrow<const Alias>> aliases;
    for(size_t i=0;i<65;++i) { auto a=attribute("k"+std::to_string(i)); input.push_back(a); auto alias=make<Alias>(a,a->name()); aliases.push_back(alias); attrs.push_back(alias->to_attribute()); }
    auto child=make<LocalRelation>(input); auto gid=attribute(VirtualColumn::grouping_id_name,duckdb::LogicalType::BIGINT);
    rejects<std::logic_error>([&] { Expand::from_grouping_sets({{}},aliases,attrs,gid,child); });
    auto old_gid=attribute(VirtualColumn::grouping_id_name,duckdb::LogicalType::INTEGER);
    rejects<std::invalid_argument>([&] { Expand::from_grouping_sets({},aliases,attrs,old_gid,child); });
    check(Expand::from_grouping_sets({},aliases,attrs,gid,child)->projections().empty(), "source width assertion occurs only when constructing a mask");
}
} // namespace

TEST(CatalystGroupingExpand, SymbolsAndRejection) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { symbols_and_rejection(); });
}

TEST(CatalystGroupingExpand, MasksAndIdentity) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { masks_and_identity(); });
}

TEST(CatalystGroupingExpand, Duplicates) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { duplicates(); });
}

TEST(CatalystGroupingExpand, Widths) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { widths(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
