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
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class Error,class F>void rejects(F action){try{action();}catch(const Error &){return;}throw std::runtime_error("expected rejection");}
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
class Hint final:public SortHint{};
auto name(const std::string &n){return std::make_shared<UnresolvedAttribute>(std::vector<std::string>{n});}
auto yes(){return std::make_shared<Literal>(duckdb::Value::BOOLEAN(true));}
auto alias(Expression::Ptr e,const std::string &n){return std::make_shared<Alias>(std::move(e),n);}
auto aggregate(Expression::Ptr argument){return std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{std::move(argument)}),AggregateMode::Complete,false);}
struct Fixture {
    std::shared_ptr<CatalogManager>manager=std::make_shared<CatalogManager>(std::make_shared<Plugin>(),std::make_shared<Session>());
    ColumnResolutionSettings settings{[](const std::string &a,const std::string &b){return a==b;},true};
    Helper helper{manager,settings};
    std::shared_ptr<ResolveReferences>refs=std::make_shared<ResolveReferences>(manager,settings,nullptr,false);
    std::shared_ptr<ResolveAggregateFunctions>rule=std::make_shared<ResolveAggregateFunctions>(nullptr,false);
    std::shared_ptr<AttributeReference>a=std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    std::shared_ptr<AttributeReference>b=std::make_shared<AttributeReference>("b",duckdb::LogicalType::BOOLEAN);
    std::shared_ptr<LocalRelation>data=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
};
// Adjacent resolution + actual cleanup factory fixture, not a default Analyzer.
class Executor final:public Analyzer {
public:
    explicit Executor(Fixture &f):Analyzer(f.manager),refs_(f.refs),rule_(f.rule){}
    Batch cleanup()const{return remove_temp_resolved_column_batch();}
    void check_analysis0(const Ptr &)const override{throw UnsupportedAnalysisPath("fixture has no CheckAnalysis");}
protected:
    bool is_view(const std::vector<std::string> &)const override{throw UnsupportedAnalysisPath("fixture has no views");}
    std::vector<Batch>batches()const override{return {{"Aggregate resolution fixture",analyzer_fixed_point(),{refs_,rule_}},remove_temp_resolved_column_batch()};}
private:const std::shared_ptr<ResolveReferences>refs_;const std::shared_ptr<ResolveAggregateFunctions>rule_;
};
void node_and_retry(){
    Fixture f;
    auto temp=std::make_shared<TempResolvedColumn>(f.a,std::vector<std::string>{"a"});
    auto tried=std::make_shared<TempResolvedColumn>(f.a,std::vector<std::string>{"a"},true);
    check(temp->resolved() && !tried->resolved() && !temp->foldable() && temp->references().empty(),"Temp state and empty references");
    check(temp->semantic_equals(*f.a) && tried->semantic_equals(*f.a) && !temp->fast_equals(*tried),"canonicalized child does not erase structural hasTried state");
    const auto fresh=ExprId::new_expr_id();
    auto updated=std::dynamic_pointer_cast<const TempResolvedColumn>(temp->transform([&](const Expression::Ptr &e)->std::optional<Expression::Ptr>{
        if(const auto a=std::dynamic_pointer_cast<const AttributeReference>(e))return a->with_expr_id(fresh);return {};
    }));
    check(updated && std::dynamic_pointer_cast<const AttributeReference>(updated->child())->expr_id()==fresh && updated->references().empty(),"ExprId rewrites traverse the real unary child");
    RemoveTempResolvedColumn cleanup;
    auto untried_input=std::make_shared<Project>(Project::ProjectList{alias(temp,"x")},f.data);
    auto tried_input=std::make_shared<Project>(Project::ProjectList{alias(tried,"x")},f.data);
    const auto unwrapped=std::dynamic_pointer_cast<const Project>(cleanup.apply(untried_input));
    const auto unresolved=std::dynamic_pointer_cast<const Project>(cleanup.apply(tried_input));
    check(std::dynamic_pointer_cast<const Alias>(unwrapped->project_list()[0])->child()==f.a &&
          dynamic_cast<const UnresolvedAttribute *>(std::dynamic_pointer_cast<const Alias>(unresolved->project_list()[0])->child().get()),"cleanup distinguishes untried child from tried original name");
    auto function=std::make_shared<UnresolvedFunction>(std::vector<std::string>{"abs"},Expression::Children{temp},false);
    auto cleaned=std::dynamic_pointer_cast<const Project>(cleanup.apply(std::make_shared<Project>(Project::ProjectList{alias(function,"pending")},f.data)));
    auto exposed=std::dynamic_pointer_cast<const UnresolvedFunction>(std::dynamic_pointer_cast<const Alias>(cleaned->project_list()[0])->child());
    check(exposed && exposed->arguments()[0]==f.a && !exposed->resolved(),"cleanup exposes genuine function arguments without claiming successful function/type analysis");
    auto fallback_a=std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    auto local=std::make_shared<LocalRelation>(LogicalPlan::Attributes{fallback_a});
    check(f.helper.resolve_expression_by_plan_output(tried,local,true)->fast_equals(*fallback_a),"hasTried basic retry binds by original name rather than stale child identity");
    auto absent=std::make_shared<TempResolvedColumn>(f.a,std::vector<std::string>{"absent"},true);
    check(f.helper.resolve_expression_by_plan_output(absent,std::make_shared<LocalRelation>(LogicalPlan::Attributes{}),true)==absent,"failed basic retry retains original hasTried candidate");
    AnalysisContext::with_new_analysis_context([&]{
        AnalysisContext::with_outer_plan(std::make_shared<Project>(Project::ProjectList{fallback_a},local),[&]{
            const auto outer=std::dynamic_pointer_cast<const OuterReference>(f.helper.resolve_cols_last_resort(tried));
            check(outer && outer->expr_id()==fallback_a->expr_id(),"hasTried participates in outer fallback");
        });
        f.manager->temp_variable_manager().create({"v"},{Identifier::of({"session"},"v"),"1",std::make_shared<Literal>(duckdb::Value::INTEGER(1))},false);
        rejects<UnsupportedAnalysisPath>([&]{f.helper.resolve_cols_last_resort(std::make_shared<TempResolvedColumn>(f.a,std::vector<std::string>{"v"},true));});
        AnalysisContext::ViewMetadata view;view.catalog_and_namespace={"prod","ns"};view.referred_temp_variable_names={{"v"}};
        AnalysisContext::with_analysis_context(view,10,[&]{
            auto stale=std::make_shared<TempResolvedColumn>(name("v"),std::vector<std::string>{"unrecorded"},true);
            check(f.helper.resolve_cols_last_resort(stale)==stale,"variable retry does not traverse a stale temporary child after a name miss");
        });
        f.manager->temp_variable_manager().clear();
    });
    auto missing=name("missing");
    auto context=std::make_shared<Aggregate>(LogicalPlan::Expressions{f.a},Aggregate::AggregateList{f.a},f.data);
    check(f.helper.resolve_col_with_agg(missing,context)==missing,"aggregate input probe miss leaves original unresolved name");
    auto duplicate=std::make_shared<LocalRelation>(LogicalPlan::Attributes{f.a,std::dynamic_pointer_cast<const Attribute>(f.a->new_instance())});
    auto ambiguous=std::make_shared<Aggregate>(LogicalPlan::Expressions{},Aggregate::AggregateList{},duplicate);
    auto ambiguous_name=name("a");
    check(f.helper.resolve_col_with_agg(ambiguous_name,ambiguous)==ambiguous_name,"aggregate input probe suppresses analysis ambiguity for later candidates");
    rejects<std::invalid_argument>([]{ResolveAggregateFunctions missing_native_collation;});
}
void having_and_outputs(){
    Fixture f;Executor executor(f);
    auto selected=alias(aggregate(f.a),"b");
    auto agg=std::make_shared<Aggregate>(LogicalPlan::Expressions{f.b},Aggregate::AggregateList{selected},f.data);
    auto having=std::make_shared<UnresolvedHaving>(name("b"),agg);
    auto phase1=std::dynamic_pointer_cast<const UnresolvedHaving>(f.refs->apply(having));
    auto candidate=std::dynamic_pointer_cast<const TempResolvedColumn>(phase1->having_condition());
    check(candidate && candidate->child()->fast_equals(*f.b),"HAVING probes input b before same-name aggregate output alias");
    const auto result=std::dynamic_pointer_cast<const Project>(executor.execute(having));
    const auto filter=result?std::dynamic_pointer_cast<const Filter>(result->child()):nullptr;
    auto lower=filter?std::dynamic_pointer_cast<const Aggregate>(filter->child()):nullptr;
    check(lower && lower->aggregate_expressions().size()==2 && filter->condition()->fast_equals(*f.b),"grouping input is added as hidden aggregate output");
    check(result->output().size()==1 && result->output()[0]->expr_id()==selected->expr_id() && !result->analyzed(),"outer Project restores original aggregate output identity without acceptance");
    auto key=alias(f.b,"key");
    auto already=std::make_shared<Aggregate>(LogicalPlan::Expressions{f.b},Aggregate::AggregateList{key},f.data);
    auto reused=std::dynamic_pointer_cast<const Filter>(executor.execute(std::make_shared<UnresolvedHaving>(name("b"),already)));
    check(reused && reused->condition()->fast_equals(*key->to_attribute()) && reused->child()->output().size()==1,"existing alias child semantic match is reused before adding outputs");
    auto invalid=std::make_shared<Aggregate>(LogicalPlan::Expressions{f.a},Aggregate::AggregateList{f.a},f.data);
    auto marked=f.rule->apply(f.refs->apply(std::make_shared<UnresolvedHaving>(name("b"),invalid)));
    const auto still=std::dynamic_pointer_cast<const UnresolvedHaving>(marked);
    const auto tried=still?std::dynamic_pointer_cast<const TempResolvedColumn>(still->having_condition()):nullptr;
    check(tried && tried->has_tried() && !tried->resolved(),"nongrouping bare column keeps HAVING shape and marks retry");
    auto rejected=std::dynamic_pointer_cast<const UnresolvedHaving>(executor.execute(std::make_shared<UnresolvedHaving>(name("b"),invalid)));
    check(rejected && dynamic_cast<const UnresolvedAttribute *>(rejected->having_condition().get()) && !rejected->analyzed(),"unresolvable HAVING returns original name after cleanup");
    auto fallback=std::make_shared<Aggregate>(LogicalPlan::Expressions{f.a},Aggregate::AggregateList{alias(yes(),"b")},f.data);
    auto retried=std::dynamic_pointer_cast<const Filter>(executor.execute(std::make_shared<UnresolvedHaving>(name("b"),fallback)));
    check(retried && retried->condition()->fast_equals(*fallback->output()[0]),"failed input candidate can resolve to output alias on a later iteration");
    auto hidden=std::make_shared<UnresolvedHaving>(aggregate(name("a")),std::make_shared<Aggregate>(LogicalPlan::Expressions{f.b},Aggregate::AggregateList{f.b},f.data));
    auto extracted=std::dynamic_pointer_cast<const Project>(executor.execute(hidden));
    check(extracted && extracted->output().size()==1 && !extracted->tree_pattern_bits().contains_pattern(TreePattern::TEMP_RESOLVED_COLUMN),"aggregate function candidate is trimmed, appended and hidden by output recovery");
    auto factory=executor.cleanup();
    check(factory.name=="Remove TempResolvedColumn" && factory.strategy.kind==Executor::Strategy::Kind::Once &&
          factory.rules.size()==1 && dynamic_cast<const RemoveTempResolvedColumn *>(factory.rules[0].get()),"Analyzer uses the actual source cleanup batch");
}
void nested_and_sort(){
    Fixture f;duckdb::DuckDB database(nullptr);duckdb::Connection connection(database);cspark::CatalystExpressionCompiler compiler(connection,AttributeSeq({}));
    auto structure=std::make_shared<AttributeReference>("s",duckdb::LogicalType::STRUCT({{"field",duckdb::LogicalType::INTEGER}}));
    auto struct_data=std::make_shared<LocalRelation>(LogicalPlan::Attributes{structure});
    auto nested_agg=std::make_shared<Aggregate>(LogicalPlan::Expressions{structure},Aggregate::AggregateList{},struct_data);
    auto field=std::make_shared<GetStructField>(structure,0,"field");
    auto [extra,expressions]=f.rule->resolve_exprs_with_aggregate({std::make_shared<TempResolvedColumn>(field,std::vector<std::string>{"s","field"})},nested_agg);
    check(extra.size()==1 && extra[0]->fast_equals(*structure) && !expressions[0]->tree_pattern_bits().contains_pattern(TreePattern::TEMP_RESOLVED_COLUMN),"nested field retries via grouped root attribute");
    auto selected=alias(aggregate(f.a),"total");
    auto agg=std::make_shared<Aggregate>(LogicalPlan::Expressions{f.b},Aggregate::AggregateList{selected},f.data);
    auto temp=std::make_shared<TempResolvedColumn>(f.b,std::vector<std::string>{"b"});
    auto unbound=std::make_shared<SortOrder>(temp,SortDirection::descending(),NullOrdering::nulls_last(),Expression::Children{temp});
    auto input=std::make_shared<Sort>(SortOrder::Ordering{unbound},true,agg);
    check(f.rule->apply(input)->fast_equals(*input),"sort resolution waits for genuine native ordering binding");
    auto order=compiler.bind_order(unbound);auto hint=std::make_shared<Hint>();
    for(bool having:{false,true}){
        LogicalPlan::Ptr child=having?LogicalPlan::Ptr(std::make_shared<Filter>(yes(),agg)):LogicalPlan::Ptr(agg);
        auto sorted=std::make_shared<Sort>(SortOrder::Ordering{order},true,child,hint);
        auto result=std::dynamic_pointer_cast<const Project>(f.rule->apply(sorted));
        auto sort=result?std::dynamic_pointer_cast<const Sort>(result->child()):nullptr;
        check(sort && sort->global() && sort->hint()==hint && sort->order()[0]->direction()==order->direction() &&
              sort->order()[0]->null_ordering()==order->null_ordering() && sort->order()[0]->native_binding()==order->native_binding() &&
              sort->order()[0]->same_order_expressions()[0]==temp,"both Sort shapes retain native binding and all ordering metadata");
        check(sort->order()[0]->child()->fast_equals(*f.b) && result->output().size()==1 && result->output()[0]->expr_id()==selected->expr_id(),"sort hidden grouping output is restored at public boundary");
        check(bool(dynamic_cast<const Filter *>(sort->child().get()))==having,"Sort(Filter(Aggregate)) retains intervening filter");
    }
}
}
int main(){ cspark::test::initialize_planner_conf();try{node_and_retry();having_and_outputs();nested_and_sort();std::cout<<"Aggregate candidate resolution contracts passed\n";}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
