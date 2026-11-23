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
#include "cspark/catalyst/analysis/resolve_grouping_analytics.hpp"
#include "cspark/catalyst/analysis/resolve_references.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/expressions/scalar_subquery.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/predicates.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/virtual_column.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void error(F action,const std::string &condition,const std::string &state) {
    try { action(); } catch (const AnalysisException &e) { check(e.condition==condition && e.sql_state==state,"error identity"); return; }
    throw std::runtime_error("expected analysis error");
}
template<class F> void unsupported(F action,const std::string &text) {
    try { action(); } catch (const UnsupportedAnalysisPath &e) { check(std::string(e.what()).find(text)!=std::string::npos,"explicit unsupported path"); return; }
    throw std::runtime_error("expected unsupported path");
}
class Session final:public SessionCatalog {
public:
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)override{f(s);}
};
class Plugin final:public CatalogPlugin {
public:void initialize(std::string,CaseInsensitiveStringMap)override{}std::string name()const override{return "spark_catalog";}
};
class Helper final:public ColumnResolutionHelper {
public:
    using ColumnResolutionHelper::ColumnResolutionHelper;
    using ColumnResolutionHelper::resolve_col_with_agg;
    using ColumnResolutionHelper::resolve_cols_last_resort;
};
// Boolean aggregate metadata only. No state, data or calculation is provided here.
class Function final:public AggregateFunction {
public:
    explicit Function(Children args):children_(std::move(args)){}
    const Children &children()const override{return children_;}
    duckdb::LogicalType data_type()const override{return duckdb::LogicalType::BOOLEAN;}
    bool nullable()const override{return true;}
    duckdb::LogicalType agg_buffer_schema()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    BufferAttributes input_agg_buffer_attributes()const override{throw std::logic_error("analysis requested state");}
    std::string node_name()const override{return "MetadataAggregateFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const Expression &)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children children)const override{return std::make_shared<Function>(std::move(children));}
private:const Children children_;
};

auto alias(Expression::Ptr e,const std::string &name) { return std::make_shared<Alias>(std::move(e),name); }
auto aggregate(Expression::Ptr e) { return std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{e}),AggregateMode::Complete,false); }
auto name(const std::string &s) { return std::make_shared<UnresolvedAttribute>(std::vector<std::string>{s}); }
struct Fixture {
    std::shared_ptr<CatalogManager> manager=std::make_shared<CatalogManager>(std::make_shared<Plugin>(),std::make_shared<Session>());
    ColumnResolutionSettings settings{[](const auto &a,const auto &b){return a==b;},true};
    std::shared_ptr<ResolveAggregateFunctions> aggs=std::make_shared<ResolveAggregateFunctions>(nullptr,false);
    ResolveGroupingAnalytics rule{manager,settings,aggs};
    std::shared_ptr<AttributeReference> a=std::make_shared<AttributeReference>("a",duckdb::LogicalType::BOOLEAN,false);
    std::shared_ptr<AttributeReference> b=std::make_shared<AttributeReference>("b",duckdb::LogicalType::BOOLEAN,false);
    std::shared_ptr<LocalRelation> data=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto cube() const { return std::make_shared<Cube>(BaseGroupingSets::Groups{{a},{b}}); }
    auto plan(Expression::Ptr groups,Aggregate::AggregateList outputs) const {
        return std::make_shared<Aggregate>(Expression::Children{groups},outputs,data);
    }
};
void expansion_and_identity() {
    Fixture f;
    const auto ae=aggregate(f.a); const auto sum=alias(ae,"agg");
    const auto gid=alias(std::make_shared<GroupingID>(Expression::Children{f.a,f.b}),"gid");
    const auto p=f.plan(f.cube(),{f.a,f.b,sum,gid});
    const TreeNodeTag<int> tag{"grouping_rule_fixture"}; p->set_tag_value(tag,7);
    auto out=std::dynamic_pointer_cast<const Aggregate>(f.rule.apply(p));
    check(out && out->resolved() && out->grouping_expressions().size()==3,"cube Aggregate closed");
    auto expand=std::dynamic_pointer_cast<const Expand>(out->child());
    auto project=std::dynamic_pointer_cast<const Project>(expand->child());
    check(project && project->child()==f.data && project->project_list().size()==4,"source input project");
    const auto &projections=expand->projections();
    check(projections.size()==4,"cube cardinality");
    for(size_t i=0;i<4;++i) {
        auto mask=std::dynamic_pointer_cast<const Literal>(projections[i].back());
        check(mask && mask->value().GetValue<int64_t>()==int64_t(i),"cube source mask order");
    }
    check(out->grouping_expressions()[0]->nullable() && out->grouping_expressions()[1]->nullable(),"expanded attrs nullable");
    check(out->aggregate_expressions()[0]->expr_id()!=f.a->expr_id(),"group select uses fresh expand identity");
    check(out->aggregate_expressions()[2]==sum && sum->child()==ae && ae->aggregate_function()->children()[0]==f.a,"aggregate args read original input");
    check(out->aggregate_expressions()[3]->expr_id()==gid->expr_id(),"outer alias identity preserved");
    auto inner=std::dynamic_pointer_cast<const Alias>(std::dynamic_pointer_cast<const Alias>(out->aggregate_expressions()[3])->child());
    check(inner && inner->child()==out->grouping_expressions().back(),"grouping_id becomes gid alias");
    check(out->get_tag_value(tag)==7 && f.rule.apply(out)==out && !out->analyzed(),"tags and stable reanalysis");
    check(out->missing_input().empty() && expand->missing_input().empty(),"input references closed");

    auto sets=std::make_shared<GroupingSets>(BaseGroupingSets::Groups{{f.a,f.b},{f.a}});
    auto partial=std::dynamic_pointer_cast<const Aggregate>(f.rule.apply(f.plan(sets,{f.a,f.b})));
    check(!partial->grouping_expressions()[0]->nullable() && partial->grouping_expressions()[1]->nullable(),"nullability only for structurally absent keys");
    auto duplicates=std::make_shared<GroupingSets>(BaseGroupingSets::Groups{{f.a},{f.a}});
    auto dup=std::dynamic_pointer_cast<const Aggregate>(f.rule.apply(f.plan(duplicates,{f.a})));
    check(dup->grouping_expressions().size()==3 && std::dynamic_pointer_cast<const Attribute>(dup->grouping_expressions().back())->name()=="_gen_grouping_pos","duplicate position remains aggregate key");
    auto empty=std::make_shared<GroupingSets>(BaseGroupingSets::Groups{},Expression::Children{f.a});
    auto zero=std::dynamic_pointer_cast<const Aggregate>(f.rule.apply(f.plan(empty,{f.a})));
    check(std::dynamic_pointer_cast<const Expand>(zero->child())->projections().empty() && !zero->grouping_expressions()[0]->nullable(),"zero selections distinct from empty set");
    auto roll=std::dynamic_pointer_cast<const Aggregate>(f.rule.apply(f.plan(std::make_shared<Rollup>(BaseGroupingSets::Groups{}),{sum})));
    check(roll->grouping_expressions().size()==1 && std::dynamic_pointer_cast<const Expand>(roll->child())->projections().size()==1,"empty rollup has gid-only key and one option");
    unsupported([&]{f.rule.apply(f.plan(f.cube(),{alias(std::make_shared<Grouping>(f.a),"g")}));},"ShiftRight");
    error([&]{f.rule.apply(f.plan(f.cube(),{alias(std::make_shared<Grouping>(std::make_shared<Literal>(duckdb::Value::INTEGER(5))),"g")}));},"GROUPING_COLUMN_MISMATCH","42803");
    auto pending=f.plan(f.cube(),{alias(name("pending"),"x")});
    check(f.rule.apply(pending)==pending,"unresolved outputs wait");
}
void grouping_id_and_filters() {
    Fixture f;
    auto plain=std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},f.data);
    error([&]{f.rule.apply(std::make_shared<Filter>(std::make_shared<GroupingID>(Expression::Children{}),plain));},"UNSUPPORTED_GROUPING_EXPRESSION","42K0E");
    auto empty_gid=std::make_shared<GroupingID>(Expression::Children{});
    check(bool(std::dynamic_pointer_cast<const Aggregate>(f.rule.apply(f.plan(f.cube(),{alias(empty_gid,"g")})))),"empty gid args mean all");
    error([&]{f.rule.apply(f.plan(f.cube(),{alias(std::make_shared<GroupingID>(Expression::Children{f.b,f.a}),"g")}));},"GROUPING_ID_COLUMN_MISMATCH","42803");
    unsupported([&]{f.rule.apply(f.plan(f.cube(),{alias(std::make_shared<Grouping>(f.a),"g")}));},"ShiftRight");
    auto outside=std::make_shared<AttributeReference>("outside",duckdb::LogicalType::BOOLEAN);
    error([&]{f.rule.apply(f.plan(f.cube(),{alias(std::make_shared<Grouping>(outside),"g")}));},"GROUPING_COLUMN_MISMATCH","42803");
    auto base=f.rule.apply(f.plan(f.cube(),{f.a,f.b}));
    auto condition=std::make_shared<IsNotNull>(empty_gid);
    auto rewritten=std::dynamic_pointer_cast<const Filter>(f.rule.apply(std::make_shared<Filter>(condition,base)));
    check(rewritten && !rewritten->condition()->resolved() && !ResolveGroupingAnalytics::has_grouping_function(rewritten->condition()),"filter produces unresolved virtual gid");
    ResolveReferences refs(f.manager,f.settings,nullptr,false);
    auto bound=refs.apply(rewritten);
    auto recovered=f.aggs->apply(bound);
    check(recovered->resolved() && recovered->output().size()==2,"real references/aggregate recovery hides added gid output");
    auto ordinary=std::make_shared<Aggregate>(Expression::Children{f.a},Aggregate::AggregateList{f.a},f.data);
    error([&]{f.rule.apply(std::make_shared<Filter>(condition,ordinary));},"UNSUPPORTED_GROUPING_EXPRESSION","42K0E");
    error([&]{f.rule.apply(std::make_shared<Filter>(condition,f.data));},"UNSUPPORTED_GROUPING_EXPRESSION","42K0E");
    auto order=std::make_shared<SortOrder>(empty_gid,SortDirection::descending(),NullOrdering::nulls_first(),Expression::Children{},NativeOrderingBinding{duckdb::LogicalType::BIGINT,duckdb::LogicalType::BIGINT});
    auto sorted=std::dynamic_pointer_cast<const Sort>(f.rule.apply(std::make_shared<Sort>(SortOrder::Ordering{order},false,base)));
    check(sorted && !sorted->global() && !sorted->order()[0]->child()->resolved() && !sorted->order()[0]->native_binding(),"sort rewrites and clears stale native proof");
}
void having_and_limits() {
    Fixture f;
    auto p=f.plan(f.cube(),{f.a});
    auto result=std::dynamic_pointer_cast<const Filter>(f.rule.apply(std::make_shared<UnresolvedHaving>(name("a"),p)));
    check(result && result->resolved() && result->output().size()==1,"HAVING resolved before unresolved child guard");
    auto child=std::dynamic_pointer_cast<const Aggregate>(result->child());
    check(std::dynamic_pointer_cast<const Attribute>(result->condition())->expr_id()==child->output()[0]->expr_id(),"HAVING condition remapped to fresh group output");
    auto extra=std::dynamic_pointer_cast<const Project>(f.rule.apply(std::make_shared<UnresolvedHaving>(aggregate(f.b),p)));
    check(extra && extra->output().size()==1 && extra->resolved(),"HAVING hidden extra aggregate output restored");
    auto filtered=std::dynamic_pointer_cast<const Filter>(extra->child());
    auto expanded=std::dynamic_pointer_cast<const Aggregate>(filtered->child());
    check(expanded->output().size()==2 && std::dynamic_pointer_cast<const Attribute>(filtered->condition())->expr_id()==expanded->output()[1]->expr_id(),"extra aggregate condition rebound");
    auto pending=std::make_shared<UnresolvedHaving>(name("unknown"),p);
    auto wait=std::dynamic_pointer_cast<const UnresolvedHaving>(f.rule.apply(pending));
    check(wait && !wait->having_condition()->resolved(),"HAVING unresolved remains available for fixed point");
    auto subquery=std::make_shared<ScalarSubquery>(std::make_shared<Project>(Project::ProjectList{f.a},f.data));
    unsupported([&]{f.rule.apply(std::make_shared<UnresolvedHaving>(subquery,p));},"ResolveSubquery");
    ResolveGroupingAnalytics legacy(f.manager,f.settings,f.aggs,true);
    auto integer=std::dynamic_pointer_cast<const Aggregate>(legacy.apply(f.plan(f.cube(),{f.a})));
    check(integer->grouping_expressions().back()->data_type()==duckdb::LogicalType::INTEGER,"legacy gid type snapshot");
    Expression::Children keys; for(int i=0;i<33;++i)keys.push_back(std::make_shared<Literal>(duckdb::Value::INTEGER(i)));
    auto too_wide=std::make_shared<GroupingSets>(BaseGroupingSets::Groups{},keys);
    error([&]{legacy.apply(f.plan(too_wide,{f.a}));},"GROUPING_SIZE_LIMIT_EXCEEDED","54000");
    auto analyzed=f.plan(f.cube(),{f.a}); analyzed->set_analyzed(); check(f.rule.apply(analyzed)==analyzed,"analyzed skipped");
}
}
int main() {try{expansion_and_identity();grouping_id_and_filters();having_and_limits();std::cout<<"grouping analysis contracts passed\n";return 0;}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
