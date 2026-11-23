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
#include "cspark/catalyst/analysis/resolve_lateral_column_alias_reference.hpp"
#include "cspark/catalyst/analysis/resolve_references.hpp"
#include "cspark/catalyst/analysis/unresolved_having.hpp"
#include "cspark/catalyst/analysis/temp_resolved_column.hpp"
#include "cspark/catalyst/analysis/analysis_context.hpp"
#include "cspark/catalyst/analysis/unresolved_function.hpp"
#include "cspark/catalyst/expressions/lateral_column_alias_reference.hpp"
#include "cspark/catalyst/expressions/aggregate/interfaces.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
namespace d=duckdb;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F> void error(F action,const std::string &condition){try{action();}catch(const AnalysisException &e){check(e.condition==condition,"unexpected analysis error");return;}throw std::runtime_error("missing error");}
class Session final:public SessionCatalog {
public:
    std::string get_current_database()const override{return "default";}
    void set_current_database(const std::string &)override{}
    void set_current_database_with_name_check(const std::string &s,const std::function<void(const std::string &)> &f)override{f(s);}
};
class Plugin final:public CatalogPlugin {
public:
    void initialize(std::string,CaseInsensitiveStringMap)override{}
    std::string name()const override{return "spark_catalog";}
};
// Metadata only. There is no C++ RNG, UDF evaluator or partition state.
class RandomFixture final : public NondeterministicExpression<LeafExpression> {
public:
    explicit RandomFixture(int64_t seed) : seed_(seed) {}
    bool nullable() const override { return false; }
    d::LogicalType data_type() const override { return d::LogicalType::DOUBLE; }
    std::string node_name() const override { return "MetadataRandomFixture"; }
    std::string arg_string(size_t) const override { return std::to_string(seed_); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &e) const override { return seed_ == static_cast<const RandomFixture &>(e).seed_; }
    size_t parameter_hash() const override { return std::hash<int64_t>{}(seed_); }
    Ptr copy_with_children(Children) const override { return std::make_shared<RandomFixture>(seed_); }
private:
    int64_t seed_;
};
// Describes a resolved aggregate only. No kernel or state implementation is supplied.
// Reference resolution must never request execution state from this fixture.
class Function final : public AggregateFunction {
public:
    explicit Function(Children args) : args_(std::move(args)) {}
    const Children &children() const override { return args_; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::INTEGER; }
    bool nullable() const override { return true; }
    duckdb::LogicalType agg_buffer_schema() const override { throw std::logic_error("execution state requested during reference resolution"); }
    BufferAttributes agg_buffer_attributes() const override { throw std::logic_error("execution state requested"); }
    BufferAttributes input_agg_buffer_attributes() const override { throw std::logic_error("execution state requested"); }
    std::string node_name() const override { return "AggregateMetadataFixture"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children args) const override { return std::make_shared<Function>(std::move(args)); }
private:
    const Children args_;
};
auto integer(){return std::make_shared<Literal>(duckdb::Value::INTEGER(1));}
auto name(const std::string &value){return std::make_shared<UnresolvedAttribute>(std::vector<std::string>{value});}
auto alias(Expression::Ptr child,const std::string &value){return std::make_shared<Alias>(std::move(child),value);}
auto leaf(){return std::make_shared<OneRowRelation>();}
struct Fixture {
    std::shared_ptr<CatalogManager> manager=std::make_shared<CatalogManager>(std::make_shared<Plugin>(),std::make_shared<Session>());
    ColumnResolutionSettings settings{[](const std::string &a,const std::string &b){return a==b;},true};
    std::shared_ptr<ResolveReferences> refs=std::make_shared<ResolveReferences>(manager,settings,nullptr,false);
    std::shared_ptr<ResolveLateralColumnAliasReference> lca=std::make_shared<ResolveLateralColumnAliasReference>();
};
// Exact adjacent-rule fixture; not a default Analyzer or full CheckAnalysis.
class Executor final:public RuleExecutor<LogicalPlan> {
public:explicit Executor(Fixture &f):refs_(f.refs),lca_(f.lca){}
protected:
    std::string name()const override{return "LCAResolutionFixture";}
    RuleExecutorSettings settings()const override{RuleExecutorSettings s;s.testing=true;return s;}
    std::vector<Batch>batches()const override{return {{"LCA fixture",fixed_point(20,true),{refs_,lca_}}};}
private:std::shared_ptr<const ResolveReferences>refs_;std::shared_ptr<const ResolveLateralColumnAliasReference>lca_;
};
void marker_contracts(){
    auto a=std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    auto marker=std::make_shared<LateralColumnAliasReference>(a,std::vector<std::string>{"a"},a);
    check(marker->children().empty() && marker->references().empty() && marker->resolved() && !marker->foldable(),"LCA hidden leaf contract");
    auto fresh=std::dynamic_pointer_cast<const LateralColumnAliasReference>(marker->new_instance());
    check(fresh->expr_id()!=marker->expr_id() && fresh->a()==a,"newInstance changes ne only");
    auto different=std::make_shared<LateralColumnAliasReference>(a,std::vector<std::string>{"x"},a);
    auto different_a=std::make_shared<LateralColumnAliasReference>(a,std::vector<std::string>{"a"},a->with_expr_id(ExprId::new_expr_id()));
    auto equal=std::make_shared<LateralColumnAliasReference>(a,std::vector<std::string>{"a"},a);
    check(!marker->fast_equals(*different) && !marker->fast_equals(*different_a) && marker->fast_equals(*equal) && marker->hash_code()==equal->hash_code(),"all hidden fields participate in structural equality/hash");
    size_t visits=0;marker->foreach([&](const Expression::Ptr &){++visits;});check(visits==1,"leaf traversal hides payload");
}
void project_contracts(){
    Fixture f;Executor executor(f);
    auto a=alias(integer(),"a"),b=alias(name("a"),"b"),c=alias(name("b"),"c");
    auto input=std::make_shared<Project>(Project::ProjectList{a,b,c},leaf());
    auto result=executor.execute(input);
    check(result->resolved() && !result->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE) && !result->analyzed(),"adjacent rules resolve chained aliases without accepting analysis");
    auto output=result->output();check(output.size()==3 && output[0]->expr_id()==a->expr_id() && output[1]->expr_id()==b->expr_id() && output[2]->expr_id()==c->expr_id(),"public output identities survive projection splitting");
    check(executor.execute(result)->fast_equals(*result),"resolved project is stable");
    auto column=std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER);
    auto data=std::make_shared<LocalRelation>(LogicalPlan::Attributes{column});
    auto shadow=std::dynamic_pointer_cast<const Project>(f.refs->apply(std::make_shared<Project>(Project::ProjectList{a,b},data)));
    check(std::dynamic_pointer_cast<const Alias>(shadow->project_list()[1])->child()->fast_equals(*column),"input column precedes LCA");
    auto random=std::make_shared<RandomFixture>(9);
    auto once=executor.execute(std::make_shared<Project>(Project::ProjectList{alias(random,"r"),alias(name("r"),"s")},leaf()));
    size_t count=0;once->foreach([&](const LogicalPlan::Ptr &p){for(const auto &e:p->expressions())e->foreach([&](const Expression::Ptr &x){if(dynamic_cast<const RandomFixture *>(x.get()))++count;});});
    check(count==1,"alias computation is pushed once rather than inlined at references");
    auto duplicate=alias(integer(),"a");
    auto duplicates=std::make_shared<Project>(Project::ProjectList{a,duplicate},leaf());
    check(f.refs->apply(duplicates)->resolved(),"unreferenced duplicate aliases are legal");
    error([&]{f.refs->apply(std::make_shared<Project>(Project::ProjectList{a,duplicate,alias(name("a"),"z")},leaf()));},"AMBIGUOUS_LATERAL_COLUMN_ALIAS");
    auto unparsed=std::make_shared<UnresolvedFunction>(std::vector<std::string>{"missing"},Expression::Children{},false);
    auto wrapped=std::dynamic_pointer_cast<const Project>(f.refs->apply(std::make_shared<Project>(Project::ProjectList{alias(unparsed,"a"),b},leaf())));
    auto marker=std::dynamic_pointer_cast<const LateralColumnAliasReference>(std::dynamic_pointer_cast<const Alias>(wrapped->project_list()[1])->child());
    check(marker && !marker->resolved(),"unresolved prior alias still becomes hidden LCA");
    AnalysisContext::with_outer_plan(std::make_shared<Project>(Project::ProjectList{column},data),[&]{
        auto protected_plan=f.refs->apply(std::make_shared<Project>(wrapped->project_list(),leaf()));
        check(!protected_plan->resolved() && !protected_plan->tree_pattern_bits().contains_pattern(TreePattern::OUTER_REFERENCE),"unresolved LCA is not captured by outer scope");
    });
    auto structure=alias(std::make_shared<Literal>(duckdb::Value::STRUCT({{"field",duckdb::Value::INTEGER(1)}})),"s");
    auto field=alias(std::make_shared<UnresolvedAttribute>(std::vector<std::string>{"s","field"}),"f");
    check(f.refs->apply(std::make_shared<Project>(Project::ProjectList{structure,field},leaf()))->resolved(),"nested fields resolve through existing native struct metadata");
    const auto phase1=f.refs->apply(std::make_shared<Project>(Project::ProjectList{a,b},leaf()));
    check(ResolveLateralColumnAliasReference(false).apply(phase1)==phase1,"disabled phase2 is stable");
    auto disabled_settings=f.settings;disabled_settings.lateral_column_alias_implicit_enabled=false;
    ResolveReferences disabled_refs(f.manager,disabled_settings,nullptr,false);
    check(!disabled_refs.apply(std::make_shared<Project>(Project::ProjectList{a,b},leaf()))->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE),"phase1 switch retains unresolved names without markers");
    auto array=std::make_shared<Literal>(duckdb::Value::LIST(duckdb::LogicalType::INTEGER,{duckdb::Value::INTEGER(1)}));
    auto generator_alias=alias(std::make_shared<Explode>(array),"generated");
    auto generator_project=f.refs->apply(std::make_shared<Project>(Project::ProjectList{generator_alias,alias(name("generated"),"copy")},leaf()));
    check(!generator_project->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE),"aliased Generator waits for ExtractGenerator rather than capturing stale output IDs");

    auto guarded=std::make_shared<Project>(Project::ProjectList{alias(std::make_shared<TempResolvedColumn>(a->to_attribute(),std::vector<std::string>{"a"}),"temp")},phase1);
    check(f.lca->apply(guarded)==guarded,"TEMP_RESOLVED_COLUMN guards entire plan");
}
void aggregate_contracts(){
    Fixture f;Executor executor(f);
    auto a=std::make_shared<AttributeReference>("a",duckdb::LogicalType::INTEGER),b=std::make_shared<AttributeReference>("b",duckdb::LogicalType::INTEGER);
    auto data=std::make_shared<LocalRelation>(LogicalPlan::Attributes{a,b});
    auto g=alias(a,"g"),h=alias(name("g"),"h");
    auto input=std::make_shared<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g,h},data);
    auto outer_aggregate=std::make_shared<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g},data);
    auto outer_having=std::make_shared<UnresolvedHaving>(integer(),outer_aggregate);
    AnalysisContext::with_outer_plan(outer_having,[&]{
        auto from_input=std::dynamic_pointer_cast<const Project>(f.refs->apply(std::make_shared<Project>(Project::ProjectList{alias(name("a"),"x")},leaf())));
        auto from_output=std::dynamic_pointer_cast<const Project>(f.refs->apply(std::make_shared<Project>(Project::ProjectList{alias(name("g"),"x")},leaf())));
        auto input_ref=std::dynamic_pointer_cast<const OuterReference>(std::dynamic_pointer_cast<const Alias>(from_input->project_list()[0])->child());
        auto output_ref=std::dynamic_pointer_cast<const OuterReference>(std::dynamic_pointer_cast<const Alias>(from_output->project_list()[0])->child());
        check(input_ref && input_ref->expr_id()==a->expr_id() && output_ref && output_ref->expr_id()==g->expr_id(),"HAVING outer scope resolves Aggregate input then output");
    });

    auto result=executor.execute(input);
    check(dynamic_cast<const Project *>(result.get()) && result->resolved() && !result->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE),"eligible Aggregate lifts expression references to Project");
    check(result->output()[0]->expr_id()==g->expr_id() && result->output()[1]->expr_id()==h->expr_id(),"aggregate output ExprIds retained");
    auto aggregate_one=std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{b}),AggregateMode::Complete,false);
    auto aggregate_two=std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{b}),AggregateMode::Complete,false);
    auto sum=alias(aggregate_one,"total");
    auto sums=std::make_shared<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{sum,alias(name("total"),"again"),alias(aggregate_two,"duplicate")},data);
    auto lifted=f.lca->apply(f.refs->apply(sums));
    auto lower=std::dynamic_pointer_cast<const Aggregate>(std::dynamic_pointer_cast<const Project>(lifted)->child());
    check(lower && lower->aggregate_expressions().size()==1,"canonicalized aggregates with different result IDs share one extracted computation");
    error([&]{f.refs->apply(std::make_shared<Aggregate>(LogicalPlan::Expressions{name("h")},Aggregate::AggregateList{g,h},data));},"UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_GROUP_BY");
    auto frame=std::make_shared<SpecifiedWindowFrame>(RowFrame,std::make_shared<UnboundedPreceding>(),std::make_shared<UnboundedFollowing>());
    auto spec=std::make_shared<WindowSpecDefinition>(Expression::Children{},SortOrder::Ordering{},frame);
    auto grouped_window=std::make_shared<WindowExpression>(std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{a}),AggregateMode::Complete,false),spec);
    auto window_input=std::make_shared<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g,h,alias(grouped_window,"window")},data);
    auto window_phase1=f.refs->apply(window_input);
    check(!window_phase1->resolved(),"Aggregate with resolved Window expressions is not a resolved operator");
    auto window_lift=f.lca->apply(window_phase1);
    check(dynamic_cast<const Project *>(window_lift.get()) && dynamic_cast<const Aggregate *>(window_lift->children()[0].get()),"Window-ready exception permits Aggregate lifting before window extraction");
    auto lca_spec=std::make_shared<WindowSpecDefinition>(Expression::Children{name("g")},SortOrder::Ordering{},frame);
    auto bad_window=std::make_shared<Project>(Project::ProjectList{g,alias(std::make_shared<WindowExpression>(integer(),lca_spec),"bad")},data);
    error([&]{f.refs->apply(bad_window);},"UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_WINDOW");
    auto invalid=std::make_shared<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g,h,b},data);
    auto invalid_phase1=f.refs->apply(invalid);
    check(dynamic_cast<const Aggregate *>(f.lca->apply(invalid_phase1).get()),"ungrouped attribute prevents lifting and preserves later error shape");
    auto invalid_function=std::make_shared<AggregateExpression>(std::make_shared<Function>(Expression::Children{name("g")}),AggregateMode::Complete,false);
    auto aggregate_lca=std::make_shared<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g,alias(invalid_function,"bad")},data);
    error([&]{f.lca->apply(f.refs->apply(aggregate_lca));},"UNSUPPORTED_FEATURE.LATERAL_COLUMN_ALIAS_IN_AGGREGATE_FUNC");
    auto inner=f.refs->apply(std::make_shared<Project>(Project::ProjectList{a,alias(integer(),"r"),alias(name("r"),"s")},data));
    auto marker=std::make_shared<LateralColumnAliasReference>(g->to_attribute(),std::vector<std::string>{"g"},g->to_attribute());
    auto top=std::make_shared<Aggregate>(LogicalPlan::Expressions{a},Aggregate::AggregateList{g,alias(marker,"h")},inner);
    auto having=std::make_shared<UnresolvedHaving>(std::make_shared<Literal>(duckdb::Value::BOOLEAN(true)),top);
    auto rewritten=std::dynamic_pointer_cast<const UnresolvedHaving>(f.lca->apply(having));
    auto preserved=rewritten?std::dynamic_pointer_cast<const Aggregate>(rewritten->child()):nullptr;
    check(preserved && !rewritten->resolved() && rewritten->output().empty(),"Having keeps direct Aggregate and unresolved node shape");
    check(preserved->aggregate_expressions()[1]->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE) && !preserved->child()->tree_pattern_bits().contains_pattern(TreePattern::LATERAL_COLUMN_ALIAS_REFERENCE),"Having protects only direct Aggregate, children still resolve");
}
}
int main(){try{marker_contracts();project_contracts();aggregate_contracts();std::cout<<"LCA two-phase contracts passed\n";}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
