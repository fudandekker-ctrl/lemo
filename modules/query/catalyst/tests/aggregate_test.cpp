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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/plans/logical/aggregate_support_adapter.hpp"
#include <iostream>

namespace {
namespace c=lemo::catalyst;namespace d=duckdb;
using Expr=c::Expression::Ptr;using Ptr=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string &s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected: "+s);}
template<class T,class... Args>auto make(Args &&...args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const c::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
// Metadata fixture only: no implementation of SUM/COUNT or aggregation state.
class Function final:public c::AggregateFunction {
    using Local=std::tuple<Children,BufferAttributes,BufferAttributes,bool>;using Stored=typename c::FieldCodec<Local>::Stored;
    struct GCArgs{PreparedOrigin origin;std::tuple<Stored>fields;};friend struct c::NodeFactory<Function>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Children args,BufferAttributes buffer,BufferAttributes input,bool ready=true){return {capture_origin(),{c::FieldCodec<Local>::store(access,Local(std::move(args),std::move(buffer),std::move(input),ready))}};}
    Local values()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    bool ready()const{return std::get<3>(fields_.get<0>());}
public:
    Function(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::AggregateFunction(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::AggregateFunction::Trace(v);fields_.Trace(v);}
    c::PlanningChildrenView<const c::Expression>children()const override{return member_view(std::get<0>(fields_.get<0>()));}
    bool resolved()const override{return ready()&&Expression::resolved();}
    bool nullable()const override{return true;}
    d::LogicalType data_type()const override{if(!ready())throw std::logic_error("unbound function type");return d::LogicalType::BIGINT;}
    d::LogicalType agg_buffer_schema()const override{return d::LogicalType::STRUCT({{"state",d::LogicalType::BLOB}});}
    BufferAttributes agg_buffer_attributes()const override{return std::get<1>(values());}
    BufferAttributes input_agg_buffer_attributes()const override{return std::get<2>(values());}
    std::string node_name()const override{return "AggregateFunctionFixture";}
    std::string arg_string(int32_t fields)const override{const auto args=children();std::string s;for(size_t i=0;i<std::min(lemo::catalyst::diagnostic_field_count(fields),args.size());++i){if(i)s+=", ";s+=args[i]->simple_string(fields);}return s;}
    std::string code_arguments()const override{return arg_string(INT32_MAX);}
    JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&e)const override{return ready()==static_cast<const Function&>(e).ready();}
    size_t parameter_hash()const override{return ready();}
    Expr copy_with_children(Children args)const override{const auto data=values();return make<Function>(std::move(args),std::get<1>(data),std::get<2>(data),std::get<3>(data));}
private:c::PlanningFields<Stored>fields_;
};
class Source final:public c::LeafNode {
    using Local=std::tuple<Attrs,std::vector<c::ExpressionSet>>;using Stored=typename c::FieldCodec<Local>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored>fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs attrs,c::DistinctKeys keys={}){return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Local>::store(access,Local(std::move(attrs),std::vector<c::ExpressionSet>(keys.begin(),keys.end())))}};}
    Local values()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    Attrs attrs()const{return std::get<0>(values());}
    c::DistinctKeys keys()const{const auto stored=std::get<1>(values());return {stored.begin(),stored.end()};}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::LeafNode::Trace(v);fields_.Trace(v);}
    Attrs output()const override{return attrs();}Attrs metadata_output()const override{return attrs();}
    std::optional<int64_t>max_rows()const override{return 20;}
    std::optional<int64_t>max_rows_per_partition()const override{return 3;}
    c::DistinctKeys distinct_keys(const c::DistinctKeyOptions&o)const override{return o.propagate_distinct_keys_enabled?keys():c::DistinctKeys{};}
    std::string node_name()const override{return "AggregateSourceFixture";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{const auto data=values();return make<Source>(std::get<0>(data),keys());}
    bool same_parameters(const c::LogicalPlan&p)const override{const auto left=values(),right=static_cast<const Source&>(p).values();const auto &a=std::get<0>(left),&b=std::get<0>(right);if(a.size()!=b.size()||keys()!=static_cast<const Source&>(p).keys())return false;for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;}
    size_t parameter_hash()const override{return attrs().size();}
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions&)const override{const auto output=attrs();return c::ExpressionSet({output[0]});}
private:c::PlanningFields<Stored>fields_;
};
class Embedded final:public c::PlanExpression<c::LogicalPlan> {
    using Empty=std::vector<cppgc::Member<const c::Expression>>;
    struct GCArgs{PreparedOrigin origin;std::tuple<cppgc::Member<const c::LogicalPlan>,Empty>fields;};friend struct c::NodeFactory<Embedded>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,PlanPtr plan){return {capture_origin(),{access.member(plan),Empty{}}};}
public:
    Embedded(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::PlanExpression<c::LogicalPlan>(access,std::move(args.origin)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::PlanExpression<c::LogicalPlan>::Trace(v);fields_.Trace(v);}
    PlanPtr plan()const override{auto access=c::CurrentAccess::get();return access.local(fields_.get<0>());}
    c::ExprId expr_id()const override{return c::ExprId(100);}
    c::PlanningBorrow<const PlanExpression>with_new_plan(PlanPtr next)const override{return make<Embedded>(next);}
    c::PlanningChildrenView<const c::Expression>children()const override{return member_view(fields_.get<1>());}
    bool nullable()const override{return true;}d::LogicalType data_type()const override{return d::LogicalType::BIGINT;}
    std::string node_name()const override{return "EmbeddedAggregateFixture";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&e)const override{return plan()->fast_equals(*static_cast<const Embedded&>(e).plan());}
    size_t parameter_hash()const override{return plan()->hash_code();}
    Expr copy_with_children(Children)const override{return make<Embedded>(plan());}
private:c::PlanningFields<cppgc::Member<const c::LogicalPlan>,Empty>fields_;
};
class Hint final:public c::AggregateHint {
    struct GCArgs{std::tuple<>fields;};friend struct c::NodeFactory<Hint>;
    static GCArgs prepare(c::PlanningOwnerAccess &){return {{}};}
public:
    Hint(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::AggregateHint(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::AggregateHint::Trace(v);fields_.Trace(v);}
private:c::PlanningFields<>fields_;
};
auto function(c::Expression::Children args,bool ready=true){
    return make<Function>(std::move(args),c::AggregateFunction::BufferAttributes{make<c::AttributeReference>("buffer",d::LogicalType::BLOB)},c::AggregateFunction::BufferAttributes{make<c::AttributeReference>("input_buffer",d::LogicalType::BLOB)},ready);
}
void wrapper_contracts(){
    auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER),predicate=make<c::AttributeReference>("predicate",d::LogicalType::BOOLEAN);
    auto fn=function({a});auto buffer=fn->input_agg_buffer_attributes()[0];
    for(auto mode:{c::AggregateMode::Partial,c::AggregateMode::PartialMerge,c::AggregateMode::Final,c::AggregateMode::Complete}){
        auto expression=make<c::AggregateExpression>(fn,mode,true,predicate,c::ExprId(71));
        bool original=mode==c::AggregateMode::Partial||mode==c::AggregateMode::Complete;
        check(expression->references().contains(*a)==original&&expression->references().contains(*buffer)==!original&&expression->references().contains(*predicate),"aggregate mode selects input vs buffer references and retains filter references");
        check(expression->data_type()==d::LogicalType::BIGINT&&buffer->data_type()==d::LogicalType::BLOB,"wrapper final result type remains distinct from input-buffer type in every mode");
        check(expression->filter_attributes().size()==1&&expression->children().size()==2&&!expression->foldable()&&!fn->foldable(),"wrapper children/filter facts and unevaluable/nonfoldable planning shape");
        check(expression->result_attribute()->expr_id()==c::ExprId(71)&&expression->result_attribute()->data_type()==d::LogicalType::BIGINT&&expression->result_attribute()->nullable(),"result attribute retains resultId and function return facts");
        check(expression->result_attribute()==expression->result_attribute(),"result attribute is lazy stable identity");
        check(expression->sql().find("DISTINCT")!=std::string::npos&&expression->sql().find("FILTER (WHERE")!=std::string::npos,"SQL preserves distinct/filter independent of phase");
        check(expression->clone()->fast_equals(*expression)&&expression->has_own_pattern(c::TreePattern::AGGREGATE_EXPRESSION),"clone and intrinsic aggregate pattern");
        auto alias=make<c::Alias>(expression,"s");check(c::AggregateExpression::contains_aggregate(*alias)&&!c::AggregateExpression::contains_aggregate(*fn),"containsAggregate recognizes actual wrapper not bare function");
    }
    c::ExprId::ProcessId first{},second{};second[0]=1;
    auto first_id=make<c::AggregateExpression>(fn,c::AggregateMode::Complete,false,std::nullopt,c::ExprId(71,first));
    auto second_id=make<c::AggregateExpression>(fn,c::AggregateMode::Complete,false,std::nullopt,c::ExprId(71,second));
    check(!first_id->fast_equals(*second_id)&&first_id->result_attribute()->expr_id()==c::ExprId(71,first),"result identities retain complete process UUID rather than numeric id only");
    auto unresolved_filter=c::UnresolvedAttribute::quoted("filter_pending");
    auto partial_resolution=make<c::AggregateExpression>(fn,c::AggregateMode::Complete,false,unresolved_filter);
    check(!partial_resolution->resolved()&&partial_resolution->result_attribute()->resolved(),"resultAttribute resolution follows function only while wrapper also requires filter resolution");
    auto complete=fn->to_aggregate_expression();check(complete->mode()==c::AggregateMode::Complete&&!complete->is_distinct()&&!complete->filter()&&!fn->default_result(),"AggregateFunction factory uses Complete/new identity/source default-result absence");
    check(complete->result_id()!=fn->to_aggregate_expression()->result_id(),"each factory call allocates independent result identity");
    auto x=c::UnresolvedAttribute::quoted("x"),y=c::UnresolvedAttribute::quoted("y");auto unresolved=function({x,y})->to_aggregate_expression();
    check(!unresolved->resolved()&&unresolved->references()==c::AttributeSet::from_expressions({x,y}),"upstream unresolved function reference case");
    auto untyped=function({a},false)->to_aggregate_expression();check(!untyped->result_attribute()->resolved(),"unresolved result attribute does not read unknown function type");
    auto changed=make<c::AttributeReference>("different",d::LogicalType::INTEGER);auto other=function({changed});
    for(auto mode:{c::AggregateMode::Partial,c::AggregateMode::PartialMerge,c::AggregateMode::Final,c::AggregateMode::Complete}){
        auto left=make<c::AggregateExpression>(fn,mode,false,std::nullopt,c::ExprId(9));auto right=make<c::AggregateExpression>(other,mode,false,std::nullopt,c::ExprId(10));
        check(left->semantic_equals(*right)==(mode==c::AggregateMode::PartialMerge||mode==c::AggregateMode::Final),"merge/final canonicalization normalizes unused original inputs but partial/complete do not");
        check(cast<const c::AggregateExpression>(left->canonicalized())->result_id()==c::ExprId(0),"canonical wrapper normalizes result identity");
    }
    rejects([&]{complete->with_new_children({c::Literal::true_literal()});},"requires AggregateFunction");
}
// Qualified facts supplied by the fixture, not UnsafeRow/native state execution.
class SupportFacts final : public c::AggregateSupportAdapter {
public:
    mutable std::vector<std::string> calls;
    bool mutable_buffers = true, stable_keys = true;
    std::optional<size_t> typed_function;
    std::string fail_on;
    void record(const std::string &event) const {
        calls.push_back(event);
        if (event == fail_on) throw std::runtime_error("aggregate support adapter failure");
    }
    bool is_mutable_buffer_type(const c::AnnotatedType &) const override { record("mutable"); return mutable_buffers; }
    bool is_binary_stable(const c::AnnotatedType &) const override { record("binary"); return stable_keys; }
    bool is_typed_imperative(c::PlanningBorrow<const c::AggregateFunction> function) const override {
        record("typed"); return typed_function && *typed_function == c::CurrentAccess::get().identity_hash(function);
    }
};
void companion_contracts() {
    const auto buffer = make<c::AttributeReference>("state", d::LogicalType::BIGINT);
    const auto key = make<c::AttributeReference>("key", d::LogicalType::INTEGER);
    const auto expression = function({key})->to_aggregate_expression();
    const auto another = function({key})->to_aggregate_expression();
    const c::PlanSchema schema{{{"state", d::LogicalType::BIGINT, true, {}, {}}}};
    check(c::Aggregate::is_aggregate_buffer_mutable({}) && c::Aggregate::supports_hash_aggregate({}, {}) &&
        !c::Aggregate::supports_object_hash_aggregate({}, {}), "source empty forall/exists metadata predicates need no backend calls");
    rejects([&] { c::Aggregate::is_aggregate_buffer_mutable(schema); }, "qualified backend");
    rejects([&] { c::Aggregate::supports_hash_aggregate(Attrs{buffer}, {}); }, "qualified backend");
    rejects([&] { c::Aggregate::supports_object_hash_aggregate({expression}, {}); }, "qualified backend");
    rejects([&] { c::Aggregate::supports_object_hash_aggregate({}, {key}); }, "qualified backend");
    SupportFacts facts;
    check(c::Aggregate::supports_hash_aggregate(Attrs{buffer, buffer}, {key, key}, &facts) &&
        facts.calls == std::vector<std::string>({"mutable", "mutable", "binary", "binary"}),
        "source hash support builds buffers first, checks all mutable fields then grouping keys in order");
    facts.calls.clear(); facts.mutable_buffers = false;
    check(!c::Aggregate::supports_hash_aggregate(Attrs{buffer}, {Expr{}}, &facts) && facts.calls == std::vector<std::string>{"mutable"},
        "nonmutable buffer short-circuits grouping validation as source conjunction");
    facts.calls.clear();
    rejects([&] { c::Aggregate::supports_hash_aggregate(Attrs{buffer, c::AttributePtr{}}, {}, &facts); }, "null Aggregate buffer attribute");
    check(facts.calls.empty(), "source eager fromAttributes finishes before buffer predicates, even when first buffer would reject");
    facts.mutable_buffers = true; facts.stable_keys = false;
    check(!c::Aggregate::supports_hash_aggregate(Attrs{buffer}, {key, Expr{}}, &facts) &&
        facts.calls == std::vector<std::string>({"mutable", "binary"}), "unstable key short-circuits later grouping entries");
    facts.calls.clear();
    check(!c::Aggregate::supports_object_hash_aggregate({c::PlanningBorrow<const c::AggregateExpression>{}}, {key}, &facts) &&
        facts.calls == std::vector<std::string>{"binary"}, "object hash checks binary stability before reading aggregate wrappers");
    facts.calls.clear(); facts.stable_keys = true;
    facts.typed_function = c::CurrentAccess::get().identity_hash(expression->aggregate_function());
    check(c::Aggregate::supports_object_hash_aggregate({expression, another}, {}, &facts) && facts.calls == std::vector<std::string>{"typed"},
        "source exists stops after first typed-imperative aggregate function");
    facts.calls.clear();
    rejects([&] { c::Aggregate::supports_object_hash_aggregate({expression, c::PlanningBorrow<const c::AggregateExpression>{}}, {}, &facts); }, "null AggregateExpression");
    check(facts.calls.empty(), "source eager map reads every function before typed-imperative exists begins");
    facts.typed_function.reset();
    check(!c::Aggregate::supports_object_hash_aggregate({expression, another}, {}, &facts) &&
        facts.calls == std::vector<std::string>({"typed", "typed"}), "qualified absence of typed functions is false, distinct from missing qualification");
    facts.calls.clear(); facts.fail_on = "binary";
    rejects([&] { c::Aggregate::supports_hash_aggregate(Attrs{buffer}, {key}, &facts); }, "aggregate support adapter failure");
    check(facts.calls == std::vector<std::string>({"mutable", "binary"}), "real provider failures propagate instead of becoming an unsupported/sort fallback");
}
void complete_description_contracts() {
    c::LogicalPlan::Expressions groups;
    c::Aggregate::AggregateList outputs;
    Attrs columns;
    for (int i = 0; i < 27; ++i) {
        auto column = make<c::AttributeReference>("aggregate_key_" + std::to_string(i), d::LogicalType::INTEGER);
        groups.push_back(column); outputs.push_back(column); columns.push_back(column);
    }
    const auto input = make<Source>(columns);
    const auto hint = make<Hint>();
    const auto aggregate = make<c::Aggregate>(groups, outputs, input, hint);
    const auto absent = make<c::Aggregate>(groups, outputs, input);
    const auto other = make<c::Aggregate>(groups, outputs, input, make<Hint>());
    const auto code = aggregate->as_code(), json = aggregate->to_json();
    check(code.find(columns.back()->as_code()) != std::string::npos && json.find(columns.back()->to_json()) != std::string::npos &&
        code.find(input->as_code()) != std::string::npos && code.find("Some(AggregateHint(identity=") != std::string::npos &&
        json.find("\"identity\":") != std::string::npos && code != absent->as_code() && json != absent->to_json() &&
        code != other->as_code() && json != other->to_json(), "complete Aggregate four-field diagnostics retain wide lists, real child and opaque hint identity");
    const auto clone = cast<const c::Aggregate>(aggregate->clone());
    check(clone && clone->fast_equals(*aggregate) && clone->hash_code() == aggregate->hash_code() && clone->hint() == hint &&
        clone->as_code() == code && clone->to_json() == json, "Aggregate clone keeps the same hint reference and complete Product identity");
    check(aggregate->arg_string(1).find("... 26 more fields") != std::string::npos &&
        absent->arg_string(0) == "[... 27 more fields], [... 27 more fields]" &&
        make<c::Aggregate>(c::LogicalPlan::Expressions{}, c::Aggregate::AggregateList{}, input)->arg_string(25).empty(),
        "human Aggregate display omits empty source sequences and truncates nonempty sequences explicitly");
}
auto aggregate_node(){
    auto a=make<c::AttributeReference>("a",d::LogicalType::BOOLEAN),b=make<c::AttributeReference>("b",d::LogicalType::INTEGER);
    auto source=make<Source>(Attrs{a,b});auto aggregate_expression=function({b})->to_aggregate_expression();auto result=make<c::Alias>(aggregate_expression,"s");
    auto hint=make<Hint>();auto grouped=make<c::Aggregate>(c::LogicalPlan::Expressions{a},c::Aggregate::AggregateList{a,result},source,hint);
    const auto rendered_key = a->simple_string(INT32_MAX);
    check(grouped->code_arguments().find("Seq(" + a->as_code() + "),Seq(" + a->as_code() + ",") == 0,
        "Aggregate constructor diagnostics retain full grouping and output expression fields");
    auto deduplicate = make<c::Deduplicate>(Attrs{a}, source);
    auto within_watermark = make<c::DeduplicateWithinWatermark>(Attrs{a}, source);
    check(deduplicate->code_arguments().find("[" + rendered_key + "],") == 0 &&
        within_watermark->code_arguments().find("[" + rendered_key + "],") == 0,
        "both Deduplicate code argument paths retain keys rather than narrowing an unlimited budget to -1");
    check(grouped->resolved()&&grouped->output()[1]->expr_id()==result->expr_id()&&grouped->metadata_output().empty(),"Aggregate resolves descriptions, preserves output identity and hides metadata");
    check(grouped->max_rows()==20&&grouped->max_rows_per_partition()==20&&!grouped->group_only()&&grouped->has_own_pattern(c::TreePattern::AGGREGATE),"grouped bounds and aggregate classification");
    auto global=make<c::Aggregate>(c::LogicalPlan::Expressions{},c::Aggregate::AggregateList{result},source);
    auto embedded=make<Embedded>(global);
    check(embedded->tree_pattern_bits().contains_pattern(c::TreePattern::AGGREGATE_EXPRESSION)&&!c::AggregateExpression::contains_aggregate(*embedded),"aggregate detection stays in expression scope despite inner-plan pattern propagation");
    check(make<c::Project>(c::Project::ProjectList{make<c::Alias>(embedded,"q")},source)->resolved(),"Project accepts aggregate expression confined to an embedded plan");
    check(global->max_rows()==1&&global->max_rows_per_partition()==1&&!global->group_only(),"global Aggregate has one-row bound even without grouping");
    check(grouped->constraints({}).contains(a),"aggregate output aliases containing aggregate wrappers do not require ordinary alias constraint binding");
    check(!make<c::Project>(c::Project::ProjectList{result},source)->resolved(),"Project rejects actual aggregate wrapper in ordinary projection");
    auto group_only=make<c::Aggregate>(c::LogicalPlan::Expressions{a,b},c::Aggregate::AggregateList{a,make<c::Alias>(b,"renamed"),make<c::Alias>(c::Literal::true_literal(),"constant")},source);
    check(group_only->group_only(),"groupOnly recognizes grouping aliases and foldable output");
    check(make<c::Aggregate>(c::LogicalPlan::Expressions{a},c::Aggregate::AggregateList{},source)->group_only(),"empty projection remains groupOnly when grouping exists");
    check(grouped->distinct_keys({})==c::DistinctKeys{c::ExpressionSet({a})},"grouping proof survives aggregate output projection");
    check(global->distinct_keys({})==c::DistinctKeys{c::ExpressionSet{}},"global Aggregate preserves meaningful empty key");
    auto lost=make<c::Aggregate>(c::LogicalPlan::Expressions{a,b},c::Aggregate::AggregateList{a},source);
    check(lost->distinct_keys({}).empty(),"missing grouping column cannot preserve composite key");
    auto keyed=make<Source>(Attrs{a,b},c::DistinctKeys{c::ExpressionSet({a})});
    check(make<c::Aggregate>(c::LogicalPlan::Expressions{a,b},c::Aggregate::AggregateList{a,b},keyed)->distinct_keys({})==c::DistinctKeys{c::ExpressionSet({a})},"stronger child key remains minimal after grouping");
    auto cloned=cast<const c::Aggregate>(grouped->clone());check(cloned->fast_equals(*grouped)&&cloned->hint()==hint,"Aggregate clone retains both expression lists and hint");
    check(cast<const c::Aggregate>(grouped->canonicalized())->hint()==hint,"Aggregate canonicalization retains hint");
    auto rewritten=cast<const c::Aggregate>(grouped->transform_expressions([&](const Expr&e)->std::optional<Expr>{if(e->fast_equals(*a))return b;return {};}));
    check(rewritten->grouping_expressions()[0]==b&&rewritten->aggregate_expressions()[0]==b&&grouped->grouping_expressions()[0]==a,"rewrites retain grouping/output field boundaries immutably");
    rejects([&]{grouped->map_expressions([](const Expr&e){return dynamic_cast<const c::Alias*>(e.operator->())?Expr(c::Literal::true_literal()):e;});},"NamedExpression outputs");
    rejects([&]{grouped->stats({true});},"_LEGACY_ERROR_TEMP_3114");
    return grouped;
}
}

TEST(Aggregate, WrapperContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { wrapper_contracts(); });
}

TEST(Aggregate, CompanionContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { companion_contracts(); });
}

TEST(Aggregate, CompleteDescriptionContracts) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](c::PlanningOwnerAccess &) { complete_description_contracts(); });
}

TEST(Aggregate, AggregateNodeAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](c::PlanningOwnerAccess &){return aggregate_node();});heap.collect();heap.invoke([&](c::PlanningOwnerAccess &access){auto grouped=access.borrow(root);check(grouped->max_rows()==20 && grouped->hint() && grouped->clone()->fast_equals(*grouped),"Root retains aggregate children, function buffers and managed hint across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
