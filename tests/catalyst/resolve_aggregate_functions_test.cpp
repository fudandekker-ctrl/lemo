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
#include "cspark/catalyst/analysis/resolve_aggregate_functions.hpp"
#include "cspark/catalyst/analysis/remove_temp_resolved_column.hpp"
#include "cspark/catalyst/analysis/temp_resolved_column.hpp"
#include "cspark/catalyst/analysis/resolve_references.hpp"
#include "cspark/catalyst/analysis/unresolved_having.hpp"
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/analysis/analyzer.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/complex_type_extractors.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/native_planning/planning_connection.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class Error,class F>void rejects(F action){try{action();}catch(const Error &){return;}throw std::runtime_error("expected rejection");}
class Session final:public SessionCatalog {
    struct GCArgs{BaseGCArgs base;};friend struct cspark::catalyst::NodeFactory<Session>;static GCArgs prepare(PlanningOwnerAccess &access){return {prepare_base(access)};}
public:
    Session(PlanningOwnerAccess &access,GCArgs &&args)noexcept:SessionCatalog(access,std::move(args.base)){}
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)const override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)const override{f(s);}
};
class Plugin final:public CatalogPlugin {
    struct GCArgs{};friend struct cspark::catalyst::NodeFactory<Plugin>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:
    Plugin(PlanningOwnerAccess &access,GCArgs &&)noexcept:CatalogPlugin(access){}
    void initialize(std::string,CaseInsensitiveStringMap)const override{}std::string name()const override{return "spark_catalog";}
};
class Helper final:public cspark::execution::PlanningHeapObject,public ColumnResolutionHelper {
    struct GCArgs{GCBase base;};friend struct cspark::catalyst::NodeFactory<Helper>;
    static GCArgs prepare(PlanningOwnerAccess &access,PlanningBorrow<const CatalogManager> manager,ColumnResolutionSettings settings){return {prepare_base(access,manager,std::move(settings))};}
public:
    Helper(PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),ColumnResolutionHelper(access,std::move(args.base)){}
    void Trace(cppgc::Visitor *v)const override{PlanningHeapObject::Trace(v);ColumnResolutionHelper::Trace(v);}
    using ColumnResolutionHelper::resolve_col_with_agg;
    using ColumnResolutionHelper::resolve_cols_last_resort;
};
// Boolean aggregate metadata only. No state, data or calculation is provided here.
class Function final:public AggregateFunction {
    using StoredChildren=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs{PreparedOrigin origin;std::tuple<StoredChildren> fields;};friend struct cspark::catalyst::NodeFactory<Function>;
    static GCArgs prepare(PlanningOwnerAccess &access,Children children){auto origin=capture_origin();return {std::move(origin),{FieldCodec<Children>::store(access,std::move(children))}};}
public:
    Function(PlanningOwnerAccess &access,GCArgs &&args)noexcept:AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{AggregateFunction::Trace(v);fields_.Trace(v);}
    PlanningChildrenView<const Expression> children()const override{return member_view(fields_.get<0>());}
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
    Ptr copy_with_children(Children children)const override{return NodeFactory<Function>::make(CurrentAccess::get(),std::move(children));}
private:PlanningFields<StoredChildren> fields_;
};
class Hint final:public SortHint{
    struct GCArgs{};friend struct cspark::catalyst::NodeFactory<Hint>;static GCArgs prepare(PlanningOwnerAccess &){return {};}
public:Hint(PlanningOwnerAccess &access,GCArgs &&)noexcept:SortHint(access){}
};
PlanningClosure<bool(const std::string &,const std::string &)> exact_names(){return PlanningClosure<bool(const std::string &,const std::string &)>::make(CurrentAccess::get(),std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const std::string &a,const std::string &b)->bool{return a==b;});}
auto name(const std::string &n){return NodeFactory<UnresolvedAttribute>::make(CurrentAccess::get(), std::vector<std::string>{n});}
auto yes(){return NodeFactory<Literal>::make(CurrentAccess::get(), duckdb::Value::BOOLEAN(true));}
auto alias(Expression::Ptr e,const std::string &n){return NodeFactory<Alias>::make(CurrentAccess::get(), std::move(e),n);}
auto aggregate(Expression::Ptr argument){return NodeFactory<AggregateExpression>::make(CurrentAccess::get(), NodeFactory<Function>::make(CurrentAccess::get(), Expression::Children{std::move(argument)}),AggregateMode::Complete,false);}
struct Fixture {
    PlanningBorrow<const CatalogManager>manager=NodeFactory<CatalogManager>::make(CurrentAccess::get(), NodeFactory<Plugin>::make(CurrentAccess::get()),NodeFactory<Session>::make(CurrentAccess::get()));
    ColumnResolutionSettings settings{exact_names(),true};
    PlanningBorrow<const Helper> helper=NodeFactory<Helper>::make(CurrentAccess::get(),manager,settings);
    PlanningBorrow<const ResolveReferences>refs=NodeFactory<ResolveReferences>::make(CurrentAccess::get(), manager,settings,nullptr,false);
    PlanningBorrow<const ResolveAggregateFunctions>rule=NodeFactory<ResolveAggregateFunctions>::make(CurrentAccess::get(), nullptr,false);
    PlanningBorrow<const AttributeReference>a=NodeFactory<AttributeReference>::make(CurrentAccess::get(), "a",duckdb::LogicalType::INTEGER);
    PlanningBorrow<const AttributeReference>b=NodeFactory<AttributeReference>::make(CurrentAccess::get(), "b",duckdb::LogicalType::BOOLEAN);
    PlanningBorrow<const LocalRelation>data=NodeFactory<LocalRelation>::make(CurrentAccess::get(), LogicalPlan::Attributes{a,b});
};
// Adjacent resolution + actual cleanup factory fixture, not a default Analyzer.
class Executor final:public Analyzer {
    struct GCArgs{BaseGCArgs base;std::tuple<cppgc::Member<const ResolveReferences>,cppgc::Member<const ResolveAggregateFunctions>> fields;};friend struct cspark::catalyst::NodeFactory<Executor>;
    static GCArgs prepare(PlanningOwnerAccess &access,Fixture &f){auto base=prepare_base(access,f.manager);return {std::move(base),{access.member(f.refs),access.member(f.rule)}};}
public:
    Executor(PlanningOwnerAccess &access,GCArgs &&args)noexcept:Analyzer(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{Analyzer::Trace(v);fields_.Trace(v);}
    Batch cleanup()const{return remove_temp_resolved_column_batch();}
    void check_analysis0(const Ptr &)const override{throw UnsupportedAnalysisPath("fixture has no CheckAnalysis");}
protected:
    bool is_view(const std::vector<std::string> &)const override{throw UnsupportedAnalysisPath("fixture has no views");}
    std::vector<Batch>batches()const override{auto access=CurrentAccess::get();return {{"Aggregate resolution fixture",analyzer_fixed_point(),{access.local(fields_.get<0>()),access.local(fields_.get<1>())}},remove_temp_resolved_column_batch()};}
private:PlanningFields<cppgc::Member<const ResolveReferences>,cppgc::Member<const ResolveAggregateFunctions>> fields_;
};
void node_and_retry(){
    Fixture f;
    auto temp=NodeFactory<TempResolvedColumn>::make(CurrentAccess::get(), f.a,std::vector<std::string>{"a"});
    auto tried=NodeFactory<TempResolvedColumn>::make(CurrentAccess::get(), f.a,std::vector<std::string>{"a"},true);
    check(temp->resolved() && !tried->resolved() && !temp->foldable() && temp->references().empty(),"Temp state and empty references");
    check(temp->semantic_equals(*f.a) && tried->semantic_equals(*f.a) && !temp->fast_equals(*tried),"canonicalized child does not erase structural hasTried state");
    const auto fresh=ExprId::new_expr_id();
    auto updated=CurrentAccess::get().cast<const TempResolvedColumn>(temp->transform([&](const Expression::Ptr &e)->std::optional<Expression::Ptr>{
        if(const auto a=CurrentAccess::get().cast<const AttributeReference>(e))return a->with_expr_id(fresh);return {};
    }));
    check(updated && CurrentAccess::get().cast<const AttributeReference>(updated->child())->expr_id()==fresh && updated->references().empty(),"ExprId rewrites traverse the real unary child");
    auto cleanup=NodeFactory<RemoveTempResolvedColumn>::make(CurrentAccess::get());
    auto untried_input=NodeFactory<Project>::make(CurrentAccess::get(), Project::ProjectList{alias(temp,"x")},f.data);
    auto tried_input=NodeFactory<Project>::make(CurrentAccess::get(), Project::ProjectList{alias(tried,"x")},f.data);
    const auto unwrapped=CurrentAccess::get().cast<const Project>(cleanup->apply(untried_input));
    const auto unresolved=CurrentAccess::get().cast<const Project>(cleanup->apply(tried_input));
    check(CurrentAccess::get().cast<const Alias>(unwrapped->project_list()[0])->child()==f.a &&
          dynamic_cast<const UnresolvedAttribute *>(&*CurrentAccess::get().cast<const Alias>(unresolved->project_list()[0])->child()),"cleanup distinguishes untried child from tried original name");
    auto function=NodeFactory<UnresolvedFunction>::make(CurrentAccess::get(), std::vector<std::string>{"abs"},Expression::Children{temp},false);
    auto cleaned=CurrentAccess::get().cast<const Project>(cleanup->apply(NodeFactory<Project>::make(CurrentAccess::get(), Project::ProjectList{alias(function,"pending")},f.data)));
    auto exposed=CurrentAccess::get().cast<const UnresolvedFunction>(CurrentAccess::get().cast<const Alias>(cleaned->project_list()[0])->child());
    check(exposed && exposed->arguments()[0]==f.a && !exposed->resolved(),"cleanup exposes genuine function arguments without claiming successful function/type analysis");
    auto fallback_a=NodeFactory<AttributeReference>::make(CurrentAccess::get(), "a",duckdb::LogicalType::INTEGER);
    auto local=NodeFactory<LocalRelation>::make(CurrentAccess::get(), LogicalPlan::Attributes{fallback_a});
    check(f.helper->resolve_expression_by_plan_output(tried,local,true)->fast_equals(*fallback_a),"hasTried basic retry binds by original name rather than stale child identity");
    auto absent=NodeFactory<TempResolvedColumn>::make(CurrentAccess::get(), f.a,std::vector<std::string>{"absent"},true);
    check(f.helper->resolve_expression_by_plan_output(absent,NodeFactory<LocalRelation>::make(CurrentAccess::get(), LogicalPlan::Attributes{}),true)==absent,"failed basic retry retains original hasTried candidate");
    AnalysisContext::with_new_analysis_context([&]{
        AnalysisContext::with_outer_plan(NodeFactory<Project>::make(CurrentAccess::get(), Project::ProjectList{fallback_a},local),[&]{
            const auto outer=CurrentAccess::get().cast<const OuterReference>(f.helper->resolve_cols_last_resort(tried));
            check(outer && outer->expr_id()==fallback_a->expr_id(),"hasTried participates in outer fallback");
        });
        f.manager->temp_variable_manager()->create({"v"},{Identifier::of({"session"},"v"),"1",NodeFactory<Literal>::make(CurrentAccess::get(), duckdb::Value::INTEGER(1))},false);
        rejects<UnsupportedAnalysisPath>([&]{f.helper->resolve_cols_last_resort(NodeFactory<TempResolvedColumn>::make(CurrentAccess::get(), f.a,std::vector<std::string>{"v"},true));});
        AnalysisContext::ViewMetadata view;view.catalog_and_namespace={"prod","ns"};view.referred_temp_variable_names={{"v"}};
        AnalysisContext::with_analysis_context(view,10,[&]{
            auto stale=NodeFactory<TempResolvedColumn>::make(CurrentAccess::get(), name("v"),std::vector<std::string>{"unrecorded"},true);
            check(f.helper->resolve_cols_last_resort(stale)==stale,"variable retry does not traverse a stale temporary child after a name miss");
        });
        f.manager->temp_variable_manager()->clear();
    });
    auto missing=name("missing");
    auto context=NodeFactory<Aggregate>::make(CurrentAccess::get(), LogicalPlan::Expressions{f.a},Aggregate::AggregateList{f.a},f.data);
    check(f.helper->resolve_col_with_agg(missing,context)==missing,"aggregate input probe miss leaves original unresolved name");
    auto duplicate=NodeFactory<LocalRelation>::make(CurrentAccess::get(), LogicalPlan::Attributes{f.a,CurrentAccess::get().cast<const Attribute>(f.a->new_instance())});
    auto ambiguous=NodeFactory<Aggregate>::make(CurrentAccess::get(), LogicalPlan::Expressions{},Aggregate::AggregateList{},duplicate);
    auto ambiguous_name=name("a");
    check(f.helper->resolve_col_with_agg(ambiguous_name,ambiguous)==ambiguous_name,"aggregate input probe suppresses analysis ambiguity for later candidates");
    rejects<std::invalid_argument>([]{NodeFactory<ResolveAggregateFunctions>::make(CurrentAccess::get());});
}
void having_and_outputs(){
    Fixture f;auto executor=NodeFactory<Executor>::make(CurrentAccess::get(),f);
    auto selected=alias(aggregate(f.a),"b");
    auto agg=NodeFactory<Aggregate>::make(CurrentAccess::get(), LogicalPlan::Expressions{f.b},Aggregate::AggregateList{selected},f.data);
    auto having=NodeFactory<UnresolvedHaving>::make(CurrentAccess::get(), name("b"),agg);
    auto phase1=CurrentAccess::get().cast<const UnresolvedHaving>(f.refs->apply(having));
    auto candidate=CurrentAccess::get().cast<const TempResolvedColumn>(phase1->having_condition());
    check(candidate && candidate->child()->fast_equals(*f.b),"HAVING probes input b before same-name aggregate output alias");
    const auto result=CurrentAccess::get().cast<const Project>(executor->execute(having));
    const auto filter=result?CurrentAccess::get().cast<const Filter>(result->child()):nullptr;
    auto lower=filter?CurrentAccess::get().cast<const Aggregate>(filter->child()):nullptr;
    check(lower && lower->aggregate_expressions().size()==2 && filter->condition()->fast_equals(*f.b),"grouping input is added as hidden aggregate output");
    check(result->output().size()==1 && result->output()[0]->expr_id()==selected->expr_id() && !result->analyzed(),"outer Project restores original aggregate output identity without acceptance");
    auto key=alias(f.b,"key");
    auto already=NodeFactory<Aggregate>::make(CurrentAccess::get(), LogicalPlan::Expressions{f.b},Aggregate::AggregateList{key},f.data);
    auto reused=CurrentAccess::get().cast<const Filter>(executor->execute(NodeFactory<UnresolvedHaving>::make(CurrentAccess::get(), name("b"),already)));
    check(reused && reused->condition()->fast_equals(*key->to_attribute()) && reused->child()->output().size()==1,"existing alias child semantic match is reused before adding outputs");
    auto invalid=NodeFactory<Aggregate>::make(CurrentAccess::get(), LogicalPlan::Expressions{f.a},Aggregate::AggregateList{f.a},f.data);
    auto marked=f.rule->apply(f.refs->apply(NodeFactory<UnresolvedHaving>::make(CurrentAccess::get(), name("b"),invalid)));
    const auto still=CurrentAccess::get().cast<const UnresolvedHaving>(marked);
    const auto tried=still?CurrentAccess::get().cast<const TempResolvedColumn>(still->having_condition()):nullptr;
    check(tried && tried->has_tried() && !tried->resolved(),"nongrouping bare column keeps HAVING shape and marks retry");
    auto rejected=CurrentAccess::get().cast<const UnresolvedHaving>(executor->execute(NodeFactory<UnresolvedHaving>::make(CurrentAccess::get(), name("b"),invalid)));
    check(rejected && dynamic_cast<const UnresolvedAttribute *>(&*rejected->having_condition()) && !rejected->analyzed(),"unresolvable HAVING returns original name after cleanup");
    auto fallback=NodeFactory<Aggregate>::make(CurrentAccess::get(), LogicalPlan::Expressions{f.a},Aggregate::AggregateList{alias(yes(),"b")},f.data);
    auto retried=CurrentAccess::get().cast<const Filter>(executor->execute(NodeFactory<UnresolvedHaving>::make(CurrentAccess::get(), name("b"),fallback)));
    check(retried && retried->condition()->fast_equals(*fallback->output()[0]),"failed input candidate can resolve to output alias on a later iteration");
    auto hidden=NodeFactory<UnresolvedHaving>::make(CurrentAccess::get(), aggregate(name("a")),NodeFactory<Aggregate>::make(CurrentAccess::get(), LogicalPlan::Expressions{f.b},Aggregate::AggregateList{f.b},f.data));
    auto extracted=CurrentAccess::get().cast<const Project>(executor->execute(hidden));
    check(extracted && extracted->output().size()==1 && !extracted->tree_pattern_bits().contains_pattern(TreePattern::TEMP_RESOLVED_COLUMN),"aggregate function candidate is trimmed, appended and hidden by output recovery");
    auto factory=executor->cleanup();
    check(factory.name=="Remove TempResolvedColumn" && factory.strategy.kind==Executor::Strategy::Kind::Once &&
          factory.rules.size()==1 && dynamic_cast<const RemoveTempResolvedColumn *>(&*factory.rules[0]),"Analyzer uses the actual source cleanup batch");
}
void nested_and_sort(){
    Fixture f;duckdb::DuckDB database(nullptr);auto owner=cspark::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));auto connection=owner.get();cspark::CatalystExpressionCompiler compiler(*connection,AttributeSeq({}));
    auto structure=NodeFactory<AttributeReference>::make(CurrentAccess::get(), "s",duckdb::LogicalType::STRUCT({{"field",duckdb::LogicalType::INTEGER}}));
    auto struct_data=NodeFactory<LocalRelation>::make(CurrentAccess::get(), LogicalPlan::Attributes{structure});
    auto nested_agg=NodeFactory<Aggregate>::make(CurrentAccess::get(), LogicalPlan::Expressions{structure},Aggregate::AggregateList{},struct_data);
    auto field=NodeFactory<GetStructField>::make(CurrentAccess::get(), structure,0,"field");
    auto [extra,expressions]=f.rule->resolve_exprs_with_aggregate({NodeFactory<TempResolvedColumn>::make(CurrentAccess::get(), field,std::vector<std::string>{"s","field"})},nested_agg);
    check(extra.size()==1 && extra[0]->fast_equals(*structure) && !expressions[0]->tree_pattern_bits().contains_pattern(TreePattern::TEMP_RESOLVED_COLUMN),"nested field retries via grouped root attribute");
    auto selected=alias(aggregate(f.a),"total");
    auto agg=NodeFactory<Aggregate>::make(CurrentAccess::get(), LogicalPlan::Expressions{f.b},Aggregate::AggregateList{selected},f.data);
    auto temp=NodeFactory<TempResolvedColumn>::make(CurrentAccess::get(), f.b,std::vector<std::string>{"b"});
    auto unbound=NodeFactory<SortOrder>::make(CurrentAccess::get(), temp,SortDirection::descending(),NullOrdering::nulls_last(),Expression::Children{temp});
    auto input=NodeFactory<Sort>::make(CurrentAccess::get(), SortOrder::Ordering{unbound},true,agg);
    check(f.rule->apply(input)->fast_equals(*input),"sort resolution waits for genuine native ordering binding");
    auto order=compiler.bind_order(unbound);auto hint=NodeFactory<Hint>::make(CurrentAccess::get());
    for(bool having:{false,true}){
        LogicalPlan::Ptr child=having?LogicalPlan::Ptr(NodeFactory<Filter>::make(CurrentAccess::get(), yes(),agg)):LogicalPlan::Ptr(agg);
        auto sorted=NodeFactory<Sort>::make(CurrentAccess::get(), SortOrder::Ordering{order},true,child,hint);
        auto result=CurrentAccess::get().cast<const Project>(f.rule->apply(sorted));
        auto sort=result?CurrentAccess::get().cast<const Sort>(result->child()):nullptr;
        check(sort && sort->global() && sort->hint()==hint && sort->order()[0]->direction()==order->direction() &&
              sort->order()[0]->null_ordering()==order->null_ordering() && sort->order()[0]->native_binding()==order->native_binding() &&
              sort->order()[0]->same_order_expressions()[0]==temp,"both Sort shapes retain native binding and all ordering metadata");
        check(sort->order()[0]->child()->fast_equals(*f.b) && result->output().size()==1 && result->output()[0]->expr_id()==selected->expr_id(),"sort hidden grouping output is restored at public boundary");
        check(bool(dynamic_cast<const Filter *>(&*sort->child()))==having,"Sort(Filter(Aggregate)) retains intervening filter");
    }
}
}
int main(){ cspark::test::initialize_planner_conf();try{cspark::execution::PlanningHeapHost host;host.invoke([](PlanningOwnerAccess &){node_and_retry();having_and_outputs();nested_and_sort();});std::cout<<"Aggregate candidate resolution contracts passed\n";}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
