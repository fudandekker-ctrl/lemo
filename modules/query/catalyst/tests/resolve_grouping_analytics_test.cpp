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
#include "lemo/catalyst/analysis/resolve_grouping_analytics.hpp"
#include "lemo/catalyst/analysis/resolve_references.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/bitwise_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/predicates.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/virtual_column.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args){auto access=lemo::execution::CurrentAccess::get();return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
using namespace lemo::catalyst;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void error(F action,const std::string &condition,const std::string &state) {
    try { action(); } catch (const AnalysisException &e) { check(e.condition==condition && e.sql_state==state,"error identity"); return; }
    throw std::runtime_error("expected analysis error");
}
template<class F> void unsupported(F action,const std::string &text) {
    try { action(); } catch (const UnsupportedAnalysisPath &e) { check(std::string(e.what()).find(text)!=std::string::npos,"explicit unsupported path"); return; }
    throw std::runtime_error("expected unsupported path");
}
class Session final : public SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct lemo::catalyst::NodeFactory<Session>;static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access)};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
};
class Plugin final : public CatalogPlugin {
    struct GCArgs{};friend struct lemo::catalyst::NodeFactory<Plugin>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}
    std::string name()const override{return "spark_catalog";}
};
ColumnResolutionSettings exact_settings(){auto access=CurrentAccess::get();return {PlanningClosure<bool(const std::string &,const std::string &)>::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;}),true};}
class Helper final:public lemo::execution::PlanningHeapObject,public ColumnResolutionHelper {
    struct GCArgs{GCBase base;};friend struct lemo::catalyst::NodeFactory<Helper>;static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> catalog,ColumnResolutionSettings settings){return {prepare_base(access,catalog,std::move(settings))};}
public:Helper(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),ColumnResolutionHelper(access,std::move(args.base)){}void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);ColumnResolutionHelper::Trace(v);}
    using ColumnResolutionHelper::resolve_col_with_agg;
    using ColumnResolutionHelper::resolve_cols_last_resort;
};
// Boolean aggregate metadata only. No state, data or calculation is provided here.
class Function final : public AggregateFunction {
    struct GCArgs{PreparedOrigin origin;std::tuple<std::vector<cppgc::Member<const Expression>>> fields;};friend struct lemo::catalyst::NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children args){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(args))}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children()const override{return this->member_view(fields_.get<0>());}
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::BOOLEAN; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("analysis requested state"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("analysis requested state"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("analysis requested state"); }
    std::string node_name() const override { return "MetadataAggregateFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children args) const override { return make_node<Function>(std::move(args)); }
private:
    PlanningFields<std::vector<cppgc::Member<const Expression>>> fields_;
};
auto alias(Expression::Ptr e,const std::string &name) { return make_node<Alias>(std::move(e),name); }
auto aggregate(Expression::Ptr e) { return make_node<AggregateExpression>(make_node<Function>(Expression::Children{e}),AggregateMode::Complete,false); }
auto name(const std::string &s) { return make_node<UnresolvedAttribute>(std::vector<std::string>{s}); }
struct Fixture {
    PlanningBorrow<const CatalogManager> manager=make_node<CatalogManager>(make_node<Plugin>(),make_node<Session>());
    ColumnResolutionSettings settings=exact_settings();
    PlanningBorrow<const ResolveAggregateFunctions> aggs=make_node<ResolveAggregateFunctions>(nullptr,false);
    PlanningBorrow<const ResolveGroupingAnalytics> rule=make_node<ResolveGroupingAnalytics>(manager,settings,aggs);
    PlanningBorrow<const AttributeReference> a=make_node<AttributeReference>("a",duckdb::LogicalType::BOOLEAN,false);
    PlanningBorrow<const AttributeReference> b=make_node<AttributeReference>("b",duckdb::LogicalType::BOOLEAN,false);
    PlanningBorrow<const LocalRelation> data=make_node<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto cube() const { return make_node<Cube>(BaseGroupingSets::Groups{{a},{b}}); }
    auto plan(Expression::Ptr groups,Aggregate::AggregateList outputs) const {
        return make_node<Aggregate>(Expression::Children{groups},outputs,data);
    }
};
void check_grouping_bit(const Fixture &fixture, const Expression::Ptr &column, int32_t position) {
    auto access = CurrentAccess::get();
    const auto result = access.cast<const Aggregate>(fixture.rule->apply(
        fixture.plan(fixture.cube(), {alias(make_node<Grouping>(column), "g")})));
    check(result && result->aggregate_expressions().size() == 1, "Grouping preserves the public projection");
    const auto output = access.cast<const Alias>(result->aggregate_expressions().at(0));
    check(!result->grouping_expressions().empty(), "Grouping requires a grouping ID key");
    const auto grouping = output ? access.cast<const Alias>(output->child()) : nullptr;
    const auto cast = grouping ? access.cast<const Cast>(grouping->child()) : nullptr;
    const auto masked = cast ? access.cast<const BitwiseAnd>(cast->child()) : nullptr;
    const auto shifted = masked ? access.cast<const ShiftRight>(masked->left()) : nullptr;
    check(cast && cast->data_type() == duckdb::LogicalType::BIGINT && shifted &&
        shifted->left() == result->grouping_expressions().back(), "Grouping extracts a bit from the actual grouping ID");
    const auto shift = access.cast<const Literal>(shifted->right());
    const auto mask = access.cast<const Literal>(masked->right());
    check(shift && shift->value() == duckdb::Value::INTEGER(position) &&
        mask && mask->value() == duckdb::Value::BIGINT(1), "Grouping uses the bit position of its requested key");
}
void expansion_and_identity() {
    Fixture f;
    const auto ae=aggregate(f.a); const auto sum=alias(ae,"agg");
    const auto gid=alias(make_node<GroupingID>(Expression::Children{f.a,f.b}),"gid");
    const auto p=f.plan(f.cube(),{f.a,f.b,sum,gid});
    const TreeNodeTag<int> tag{"grouping_rule_fixture"}; p->set_tag_value(tag,7);
    auto out=CurrentAccess::get().cast<const Aggregate>(f.rule->apply(p));
    check(out && out->resolved() && out->grouping_expressions().size()==3,"cube Aggregate closed");
    auto expand=CurrentAccess::get().cast<const Expand>(out->child());
    auto project=CurrentAccess::get().cast<const Project>(expand->child());
    check(project && project->child()==f.data && project->project_list().size()==4,"source input project");
    const auto &projections=expand->projections();
    check(projections.size()==4,"cube cardinality");
    for(size_t i=0;i<4;++i) {
        check(!projections.at(i).empty(), "cube option contains a grouping ID");
        auto mask=CurrentAccess::get().cast<const Literal>(projections.at(i).back());
        check(mask && mask->value().GetValue<int64_t>()==int64_t(i),"cube source mask order");
    }
    check(out->grouping_expressions().at(0)->nullable() && out->grouping_expressions().at(1)->nullable(),"expanded attrs nullable");
    check(out->aggregate_expressions().at(0)->expr_id()!=f.a->expr_id(),"group select uses fresh expand identity");
    check(out->aggregate_expressions().at(2)==sum && sum->child()==ae && ae->aggregate_function()->children()[0]==f.a,"aggregate args read original input");
    check(out->aggregate_expressions().at(3)->expr_id()==gid->expr_id(),"outer alias identity preserved");
    auto inner=CurrentAccess::get().cast<const Alias>(CurrentAccess::get().cast<const Alias>(out->aggregate_expressions().at(3))->child());
    check(inner && inner->child()==out->grouping_expressions().back(),"grouping_id becomes gid alias");
    check(out->get_tag_value(tag)==7 && f.rule->apply(out)==out && !out->analyzed(),"tags and stable reanalysis");
    check(out->missing_input().empty() && expand->missing_input().empty(),"input references closed");

    auto sets=make_node<GroupingSets>(BaseGroupingSets::Groups{{f.a,f.b},{f.a}});
    auto partial=CurrentAccess::get().cast<const Aggregate>(f.rule->apply(f.plan(sets,{f.a,f.b})));
    check(!partial->grouping_expressions().at(0)->nullable() && partial->grouping_expressions().at(1)->nullable(),"nullability only for structurally absent keys");
    auto duplicates=make_node<GroupingSets>(BaseGroupingSets::Groups{{f.a},{f.a}});
    auto dup=CurrentAccess::get().cast<const Aggregate>(f.rule->apply(f.plan(duplicates,{f.a})));
    check(dup->grouping_expressions().size()==3 && CurrentAccess::get().cast<const Attribute>(dup->grouping_expressions().back())->name()=="_gen_grouping_pos","duplicate position remains aggregate key");
    auto empty=make_node<GroupingSets>(BaseGroupingSets::Groups{},Expression::Children{f.a});
    auto zero=CurrentAccess::get().cast<const Aggregate>(f.rule->apply(f.plan(empty,{f.a})));
    check(CurrentAccess::get().cast<const Expand>(zero->child())->projections().empty() && !zero->grouping_expressions().at(0)->nullable(),"zero selections distinct from empty set");
    auto roll=CurrentAccess::get().cast<const Aggregate>(f.rule->apply(f.plan(make_node<Rollup>(BaseGroupingSets::Groups{}),{sum})));
    check(roll->grouping_expressions().size()==1 && CurrentAccess::get().cast<const Expand>(roll->child())->projections().size()==1,"empty rollup has gid-only key and one option");
    check_grouping_bit(f, f.a, 1);
    error([&]{f.rule->apply(f.plan(f.cube(),{alias(make_node<Grouping>(make_node<Literal>(duckdb::Value::INTEGER(5))),"g")}));},"GROUPING_COLUMN_MISMATCH","42803");
    auto pending=f.plan(f.cube(),{alias(name("pending"),"x")});
    check(f.rule->apply(pending)==pending,"unresolved outputs wait");
}
void grouping_id_and_filters() {
    Fixture f;
    auto plain=make_node<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},f.data);
    error([&]{f.rule->apply(make_node<Filter>(make_node<GroupingID>(Expression::Children{}),plain));},"UNSUPPORTED_GROUPING_EXPRESSION","42K0E");
    auto empty_gid=make_node<GroupingID>(Expression::Children{});
    check(bool(CurrentAccess::get().cast<const Aggregate>(f.rule->apply(f.plan(f.cube(),{alias(empty_gid,"g")})))),"empty gid args mean all");
    error([&]{f.rule->apply(f.plan(f.cube(),{alias(make_node<GroupingID>(Expression::Children{f.b,f.a}),"g")}));},"GROUPING_ID_COLUMN_MISMATCH","42803");
    check_grouping_bit(f, f.b, 0);
    auto outside=make_node<AttributeReference>("outside",duckdb::LogicalType::BOOLEAN);
    error([&]{f.rule->apply(f.plan(f.cube(),{alias(make_node<Grouping>(outside),"g")}));},"GROUPING_COLUMN_MISMATCH","42803");
    auto base=f.rule->apply(f.plan(f.cube(),{f.a,f.b}));
    auto condition=make_node<IsNotNull>(empty_gid);
    auto rewritten=CurrentAccess::get().cast<const Filter>(f.rule->apply(make_node<Filter>(condition,base)));
    check(rewritten && !rewritten->condition()->resolved() && !ResolveGroupingAnalytics::has_grouping_function(rewritten->condition()),"filter produces unresolved virtual gid");
    auto refs=make_node<ResolveReferences>(f.manager,f.settings,PlanningBorrow<const CollationRulesRunner>{},false);
    auto bound=refs->apply(rewritten);
    auto recovered=f.aggs->apply(bound);
    check(recovered->resolved() && recovered->output().size()==2,"real references/aggregate recovery hides added gid output");
    auto ordinary=make_node<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},f.data);
    error([&]{f.rule->apply(make_node<Filter>(condition,ordinary));},"UNSUPPORTED_GROUPING_EXPRESSION","42K0E");
    error([&]{f.rule->apply(make_node<Filter>(condition,f.data));},"UNSUPPORTED_GROUPING_EXPRESSION","42K0E");
    auto order=make_node<SortOrder>(empty_gid,SortDirection::descending(),NullOrdering::nulls_first(),Expression::Children{},NativeOrderingBinding{duckdb::LogicalType::BIGINT,duckdb::LogicalType::BIGINT});
    auto sorted=CurrentAccess::get().cast<const Sort>(f.rule->apply(make_node<Sort>(SortOrder::Ordering{order},false,base)));
    check(sorted && !sorted->global() && !sorted->order().at(0)->child()->resolved() && !sorted->order().at(0)->native_binding(),"sort rewrites and clears stale native proof");
}
void having_and_limits() {
    Fixture f;
    auto p=f.plan(f.cube(),{f.a});
    auto result=CurrentAccess::get().cast<const Filter>(f.rule->apply(make_node<UnresolvedHaving>(name("a"),p)));
    check(result && result->resolved() && result->output().size()==1,"HAVING resolved before unresolved child guard");
    auto child=CurrentAccess::get().cast<const Aggregate>(result->child());
    check(CurrentAccess::get().cast<const Attribute>(result->condition())->expr_id()==child->output().at(0)->expr_id(),"HAVING condition remapped to fresh group output");
    auto extra=CurrentAccess::get().cast<const Project>(f.rule->apply(make_node<UnresolvedHaving>(aggregate(f.b),p)));
    check(extra && extra->output().size()==1 && extra->resolved(),"HAVING hidden extra aggregate output restored");
    auto filtered=CurrentAccess::get().cast<const Filter>(extra->child());
    auto expanded=CurrentAccess::get().cast<const Aggregate>(filtered->child());
    check(expanded->output().size()==2 && CurrentAccess::get().cast<const Attribute>(filtered->condition())->expr_id()==expanded->output().at(1)->expr_id(),"extra aggregate condition rebound");
    auto pending=make_node<UnresolvedHaving>(name("unknown"),p);
    auto wait=CurrentAccess::get().cast<const UnresolvedHaving>(f.rule->apply(pending));
    check(wait && !wait->having_condition()->resolved(),"HAVING unresolved remains available for fixed point");
    auto subquery=make_node<ScalarSubquery>(make_node<Project>(Project::ProjectList{f.a},f.data));
    unsupported([&]{f.rule->apply(make_node<UnresolvedHaving>(subquery,p));},"ResolveSubquery");
    auto expanded_gid=CurrentAccess::get().cast<const Aggregate>(f.rule->apply(f.plan(f.cube(),{f.a})));
    check(!expanded_gid->grouping_expressions().empty() && expanded_gid->grouping_expressions().back()->data_type()==duckdb::LogicalType::BIGINT,"gid has fixed BIGINT type");
    Expression::Children keys; for(int i=0;i<64;++i)keys.push_back(make_node<Literal>(duckdb::Value::INTEGER(i)));
    auto widest=make_node<GroupingSets>(BaseGroupingSets::Groups{},keys);
    f.rule->apply(f.plan(widest,{alias(keys[0],"k")}));
    keys.push_back(make_node<Literal>(duckdb::Value::INTEGER(64)));
    auto too_wide=make_node<GroupingSets>(BaseGroupingSets::Groups{},keys);
    error([&]{f.rule->apply(f.plan(too_wide,{alias(keys[0],"k")}));},"GROUPING_SIZE_LIMIT_EXCEEDED","54000");
    auto analyzed=f.plan(f.cube(),{f.a}); analyzed->set_analyzed(); check(f.rule->apply(analyzed)==analyzed,"analyzed skipped");
}
}

TEST(CatalystResolveGroupingAnalytics, ExpansionAndIdentity) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { expansion_and_identity(); });
}

TEST(CatalystResolveGroupingAnalytics, GroupingIdAndFilters) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { grouping_id_and_filters(); });
}

TEST(CatalystResolveGroupingAnalytics, HavingAndLimits) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { having_and_limits(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
