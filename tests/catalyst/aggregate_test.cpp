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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include <iostream>

namespace {
namespace c=cspark::catalyst;namespace d=duckdb;
using Expr=c::Expression::Ptr;using Ptr=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string &s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected: "+s);}
// Metadata fixture only: no implementation of SUM/COUNT or aggregation state.
class Function final:public c::AggregateFunction {
public:
    Function(Children args,BufferAttributes buffer,BufferAttributes input,bool ready=true):args_(std::move(args)),buffer_(std::move(buffer)),input_(std::move(input)),ready_(ready){}
    const Children&children()const override{return args_;}
    bool resolved()const override{return ready_&&Expression::resolved();}
    bool nullable()const override{return true;}
    d::LogicalType data_type()const override{if(!ready_)throw std::logic_error("unbound function type");return d::LogicalType::BIGINT;}
    d::LogicalType agg_buffer_schema()const override{return d::LogicalType::STRUCT({{"state",d::LogicalType::BLOB}});}
    BufferAttributes agg_buffer_attributes()const override{return buffer_;}
    BufferAttributes input_agg_buffer_attributes()const override{return input_;}
    std::string node_name()const override{return "AggregateFunctionFixture";}
    std::string arg_string(size_t fields)const override{std::string s;for(size_t i=0;i<std::min(fields,args_.size());++i){if(i)s+=", ";s+=args_[i]->simple_string(fields);}return s;}
    std::string code_arguments()const override{return arg_string(args_.size());}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&e)const override{return ready_==static_cast<const Function&>(e).ready_;}
    size_t parameter_hash()const override{return ready_;}
    Expr copy_with_children(Children args)const override{return std::make_shared<Function>(std::move(args),buffer_,input_,ready_);}
private:const Children args_;const BufferAttributes buffer_,input_;const bool ready_;
};
class Source final:public c::LeafNode {
public:
    Source(Attrs attrs,c::DistinctKeys keys={}):attrs_(std::move(attrs)),keys_(std::move(keys)){}
    Attrs output()const override{return attrs_;}
    Attrs metadata_output()const override{return attrs_;}
    std::optional<int64_t>max_rows()const override{return 20;}
    std::optional<int64_t>max_rows_per_partition()const override{return 3;}
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions&o)const override{return o.propagate_distinct_keys_enabled?keys_:c::DistinctKeys{};}
    std::string node_name()const override{return "AggregateSourceFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return std::make_shared<Source>(attrs_,keys_);}
    bool same_parameters(const c::LogicalPlan&p)const override{const auto&s=static_cast<const Source&>(p);if(attrs_.size()!=s.attrs_.size()||keys_!=s.keys_)return false;for(size_t i=0;i<attrs_.size();++i)if(!attrs_[i]->fast_equals(*s.attrs_[i]))return false;return true;}
    size_t parameter_hash()const override{return attrs_.size();}
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions&)const override{return c::ExpressionSet({attrs_[0]});}
private:const Attrs attrs_;const c::DistinctKeys keys_;
};
class Embedded final:public c::PlanExpression<c::LogicalPlan> {
public:
    explicit Embedded(PlanPtr plan):plan_(std::move(plan)){}
    const PlanPtr&plan()const override{return plan_;}
    c::ExprId expr_id()const override{return c::ExprId(100);}
    std::shared_ptr<const PlanExpression>with_new_plan(PlanPtr plan)const override{return std::make_shared<Embedded>(std::move(plan));}
    const Children&children()const override{return empty_;}
    bool nullable()const override{return true;}
    d::LogicalType data_type()const override{return d::LogicalType::BIGINT;}
    std::string node_name()const override{return "EmbeddedAggregateFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&e)const override{return plan_->fast_equals(*static_cast<const Embedded&>(e).plan_);}
    size_t parameter_hash()const override{return plan_->hash_code();}
    Expr copy_with_children(Children)const override{return std::make_shared<Embedded>(plan_);}
private:const PlanPtr plan_;const Children empty_;
};
struct Hint final:c::AggregateHint{};
std::shared_ptr<Function> function(c::Expression::Children args,bool ready=true){
    return std::make_shared<Function>(std::move(args),c::AggregateFunction::BufferAttributes{std::make_shared<c::AttributeReference>("buffer",d::LogicalType::BLOB)},c::AggregateFunction::BufferAttributes{std::make_shared<c::AttributeReference>("input_buffer",d::LogicalType::BLOB)},ready);
}
void wrapper_contracts(){
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::INTEGER),predicate=std::make_shared<c::AttributeReference>("predicate",d::LogicalType::BOOLEAN);
    auto fn=function({a});auto buffer=fn->input_agg_buffer_attributes()[0];
    for(auto mode:{c::AggregateMode::Partial,c::AggregateMode::PartialMerge,c::AggregateMode::Final,c::AggregateMode::Complete}){
        auto expression=std::make_shared<c::AggregateExpression>(fn,mode,true,predicate,c::ExprId(71));
        bool original=mode==c::AggregateMode::Partial||mode==c::AggregateMode::Complete;
        check(expression->references().contains(*a)==original&&expression->references().contains(*buffer)==!original&&expression->references().contains(*predicate),"aggregate mode selects input vs buffer references and retains filter references");
        check(expression->data_type()==d::LogicalType::BIGINT&&buffer->data_type()==d::LogicalType::BLOB,"wrapper final result type remains distinct from input-buffer type in every mode");
        check(expression->filter_attributes().size()==1&&expression->children().size()==2&&!expression->foldable()&&!fn->foldable(),"wrapper children/filter facts and unevaluable/nonfoldable planning shape");
        check(expression->result_attribute()->expr_id()==c::ExprId(71)&&expression->result_attribute()->data_type()==d::LogicalType::BIGINT&&expression->result_attribute()->nullable(),"result attribute retains resultId and function return facts");
        check(expression->result_attribute()==expression->result_attribute(),"result attribute is lazy stable identity");
        check(expression->sql().find("DISTINCT")!=std::string::npos&&expression->sql().find("FILTER (WHERE")!=std::string::npos,"SQL preserves distinct/filter independent of phase");
        check(expression->clone()->fast_equals(*expression)&&expression->has_own_pattern(c::TreePattern::AGGREGATE_EXPRESSION),"clone and intrinsic aggregate pattern");
        auto alias=std::make_shared<c::Alias>(expression,"s");check(c::AggregateExpression::contains_aggregate(*alias)&&!c::AggregateExpression::contains_aggregate(*fn),"containsAggregate recognizes actual wrapper not bare function");
    }
    c::ExprId::ProcessId first{},second{};second[0]=1;
    auto first_id=std::make_shared<c::AggregateExpression>(fn,c::AggregateMode::Complete,false,std::nullopt,c::ExprId(71,first));
    auto second_id=std::make_shared<c::AggregateExpression>(fn,c::AggregateMode::Complete,false,std::nullopt,c::ExprId(71,second));
    check(!first_id->fast_equals(*second_id)&&first_id->result_attribute()->expr_id()==c::ExprId(71,first),"result identities retain complete process UUID rather than numeric id only");
    auto unresolved_filter=c::UnresolvedAttribute::quoted("filter_pending");
    auto partial_resolution=std::make_shared<c::AggregateExpression>(fn,c::AggregateMode::Complete,false,unresolved_filter);
    check(!partial_resolution->resolved()&&partial_resolution->result_attribute()->resolved(),"resultAttribute resolution follows function only while wrapper also requires filter resolution");
    auto complete=fn->to_aggregate_expression();check(complete->mode()==c::AggregateMode::Complete&&!complete->is_distinct()&&!complete->filter()&&!fn->default_result(),"AggregateFunction factory uses Complete/new identity/source default-result absence");
    check(complete->result_id()!=fn->to_aggregate_expression()->result_id(),"each factory call allocates independent result identity");
    auto x=c::UnresolvedAttribute::quoted("x"),y=c::UnresolvedAttribute::quoted("y");auto unresolved=function({x,y})->to_aggregate_expression();
    check(!unresolved->resolved()&&unresolved->references()==c::AttributeSet::from_expressions({x,y}),"upstream unresolved function reference case");
    auto untyped=function({a},false)->to_aggregate_expression();check(!untyped->result_attribute()->resolved(),"unresolved result attribute does not read unknown function type");
    auto changed=std::make_shared<c::AttributeReference>("different",d::LogicalType::INTEGER);auto other=function({changed});
    for(auto mode:{c::AggregateMode::Partial,c::AggregateMode::PartialMerge,c::AggregateMode::Final,c::AggregateMode::Complete}){
        auto left=std::make_shared<c::AggregateExpression>(fn,mode,false,std::nullopt,c::ExprId(9));auto right=std::make_shared<c::AggregateExpression>(other,mode,false,std::nullopt,c::ExprId(10));
        check(left->semantic_equals(*right)==(mode==c::AggregateMode::PartialMerge||mode==c::AggregateMode::Final),"merge/final canonicalization normalizes unused original inputs but partial/complete do not");
        check(std::static_pointer_cast<const c::AggregateExpression>(left->canonicalized())->result_id()==c::ExprId(0),"canonical wrapper normalizes result identity");
    }
    rejects([&]{complete->with_new_children({c::Literal::true_literal()});},"requires AggregateFunction");
}
void aggregate_node(){
    auto a=std::make_shared<c::AttributeReference>("a",d::LogicalType::BOOLEAN),b=std::make_shared<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=std::make_shared<Source>(Attrs{a,b});auto aggregate_expression=function({b})->to_aggregate_expression();auto result=std::make_shared<c::Alias>(aggregate_expression,"s");
    auto hint=std::make_shared<Hint>();auto grouped=std::make_shared<c::Aggregate>(c::LogicalPlan::Expressions{a},c::Aggregate::AggregateList{a,result},source,hint);
    check(grouped->resolved()&&grouped->output()[1]->expr_id()==result->expr_id()&&grouped->metadata_output().empty(),"Aggregate resolves descriptions, preserves output identity and hides metadata");
    check(grouped->max_rows()==20&&grouped->max_rows_per_partition()==20&&!grouped->group_only()&&grouped->has_own_pattern(c::TreePattern::AGGREGATE),"grouped bounds and aggregate classification");
    auto global=std::make_shared<c::Aggregate>(c::LogicalPlan::Expressions{},c::Aggregate::AggregateList{result},source);
    auto embedded=std::make_shared<Embedded>(global);
    check(embedded->tree_pattern_bits().contains_pattern(c::TreePattern::AGGREGATE_EXPRESSION)&&!c::AggregateExpression::contains_aggregate(*embedded),"aggregate detection stays in expression scope despite inner-plan pattern propagation");
    check(std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(embedded,"q")},source)->resolved(),"Project accepts aggregate expression confined to an embedded plan");
    check(global->max_rows()==1&&global->max_rows_per_partition()==1&&!global->group_only(),"global Aggregate has one-row bound even without grouping");
    check(grouped->constraints({}).contains(a),"aggregate output aliases containing aggregate wrappers do not require ordinary alias constraint binding");
    check(!std::make_shared<c::Project>(c::Project::ProjectList{result},source)->resolved(),"Project rejects actual aggregate wrapper in ordinary projection");
    auto group_only=std::make_shared<c::Aggregate>(c::LogicalPlan::Expressions{a,b},c::Aggregate::AggregateList{a,std::make_shared<c::Alias>(b,"renamed"),std::make_shared<c::Alias>(c::Literal::true_literal(),"constant")},source);
    check(group_only->group_only(),"groupOnly recognizes grouping aliases and foldable output");
    check(std::make_shared<c::Aggregate>(c::LogicalPlan::Expressions{a},c::Aggregate::AggregateList{},source)->group_only(),"empty projection remains groupOnly when grouping exists");
    check(grouped->distinct_keys({})==c::DistinctKeys{c::ExpressionSet({a})},"grouping proof survives aggregate output projection");
    check(global->distinct_keys({})==c::DistinctKeys{c::ExpressionSet{}},"global Aggregate preserves meaningful empty key");
    auto lost=std::make_shared<c::Aggregate>(c::LogicalPlan::Expressions{a,b},c::Aggregate::AggregateList{a},source);
    check(lost->distinct_keys({}).empty(),"missing grouping column cannot preserve composite key");
    auto keyed=std::make_shared<Source>(Attrs{a,b},c::DistinctKeys{c::ExpressionSet({a})});
    check(std::make_shared<c::Aggregate>(c::LogicalPlan::Expressions{a,b},c::Aggregate::AggregateList{a,b},keyed)->distinct_keys({})==c::DistinctKeys{c::ExpressionSet({a})},"stronger child key remains minimal after grouping");
    auto cloned=std::static_pointer_cast<const c::Aggregate>(grouped->clone());check(cloned->fast_equals(*grouped)&&cloned->hint()==hint,"Aggregate clone retains both expression lists and hint");
    check(std::static_pointer_cast<const c::Aggregate>(grouped->canonicalized())->hint()==hint,"Aggregate canonicalization retains hint");
    auto rewritten=std::static_pointer_cast<const c::Aggregate>(grouped->transform_expressions([&](const Expr&e)->std::optional<Expr>{if(e->fast_equals(*a))return b;return {};}));
    check(rewritten->grouping_expressions()[0]==b&&rewritten->aggregate_expressions()[0]==b&&grouped->grouping_expressions()[0]==a,"rewrites retain grouping/output field boundaries immutably");
    rejects([&]{grouped->map_expressions([](const Expr&e){return dynamic_cast<const c::Alias*>(e.get())?Expr(c::Literal::true_literal()):e;});},"NamedExpression outputs");
    rejects([&]{grouped->stats({true});},"_LEGACY_ERROR_TEMP_3114");
}
}
int main(){try{wrapper_contracts();aggregate_node();std::cout<<"Aggregate planning contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
