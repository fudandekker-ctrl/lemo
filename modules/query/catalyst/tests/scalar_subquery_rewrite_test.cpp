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
#include "planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "lemo/catalyst/optimizer/pullup_correlated_predicates.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/expressions/random_expressions.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <duckdb.hpp>
#include <duckdb/common/exception.hpp>
#include <iostream>
#include <type_traits>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Names=Project::ProjectList;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class T,class U>auto as(const PlanningBorrow<const U>&p){auto r=planning_cast<const T>(p);if(!r)throw std::runtime_error("unexpected scalar rewrite shape: " + p->tree_string());return r;}
template<class Error,class F>void rejects(F f,const char*m){bool bad=false;try{f();}catch(const Error&){bad=true;}check(bad,m);}
auto attr(const std::string&n){return make<AttributeReference>(n,duckdb::LogicalType::INTEGER,true);}
auto lit(int n){return make<Literal>(duckdb::Value::INTEGER(n));}
// Unknown cardinality metadata only, without a data source or row evaluation.
class UnknownRows final:public LeafNode {
 using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
 struct GCArgs{PreparedOrigin origin;LeafLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredOutput>fields;};friend struct NodeFactory<UnknownRows>;
 static GCArgs prepare(PlanningOwnerAccess &access,Attributes output){StoredOutput stored;for(const auto &a:output)stored.push_back(access.member(a));return {capture_origin(),prepare_children(access,{}),{std::move(stored)}};}
public:
 UnknownRows(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
 void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
 Attributes output()const override{auto access=CurrentAccess::get();Attributes output;for(const auto &a:fields_.get<0>())output.push_back(access.local(a));return output;}
 std::string node_name()const override{return "UnknownRowsMetadataFixture";}
 std::string arg_string(int32_t)const override{return {};}
 std::string code_arguments()const override{return {};}
 JsonFields json_fields()const override{return {};}
protected:
 Expressions expression_arguments()const override{const auto a=output();return {a.begin(),a.end()};}
 Ptr copy_with_expressions(Expressions expressions)const override{Attributes attrs;for(const auto &e:expressions){auto a=planning_cast<const Attribute>(e);if(!a)throw std::logic_error("attribute required");attrs.push_back(a);}return make<UnknownRows>(std::move(attrs));}
 Ptr copy_with_children(Children children)const override{if(!children.empty())throw std::logic_error("leaf");return make<UnknownRows>(output());}
 bool same_parameters(const LogicalPlan &plan)const override{const auto &other=static_cast<const UnknownRows&>(plan);const auto a=output(),b=other.output();if(a.size()!=b.size())return false;for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;}
 size_t parameter_hash()const override{size_t h=0;for(const auto &a:output())h^=a->hash_code();return h;}
private:PlanningFields<StoredOutput>fields_;
};
auto relation(LogicalPlan::Attributes a){return make<UnknownRows>(std::move(a));}
Expr eq(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return s.domain.bind_comparison(make<EqualTo>(a,b));}
Expr gt(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return s.domain.bind_comparison(make<GreaterThan>(a,b));}
Plan host(Expr e,Plan input){return make<Project>(Names{make<Alias>(e,"result")},input);}
auto scalar(Plan inner,const AttributePtr&outer,std::shared_ptr<const HintInfo>hint={}){return make<ScalarSubquery>(inner,Expression::Children{outer},ExprId::new_expr_id(),Expression::Children{},hint);}
std::vector<PlanningBorrow<const Join>> joins(const Plan&p){return p->collect<PlanningBorrow<const Join>>([](const Plan&n)->std::optional<PlanningBorrow<const Join>>{if(auto j=planning_cast<const Join>(n))return j;return {};});}
void no_scalar(const Plan&p){p->foreach([](const Plan&n){for(const auto&e:n->expressions())check(!ScalarSubquery::has_correlated_scalar_subquery(*e),"correlated scalar removed from ordinary expressions");});}
struct Fixture {
 std::shared_ptr<duckdb::Connection> connection;
 DecorrelateInnerQueryServices services;
 ScalarSubqueryRewriteOptions options;
 explicit Fixture(lemo::NativePlanningConnection lease):connection(lease.get()){
  auto backend=make<lemo::NativeSetOperationBackend>(lease);
  using BackendCaptures=std::tuple<PlanningBorrow<const lemo::NativeSetOperationBackend>>;
  services.domain.bind_comparison=closure<CorrelationComparisonBinder>(BackendCaptures{backend},[](PlanningOwnerAccess &,const BackendCaptures &captures,PlanningBorrow<const BinaryComparison> e){return std::get<0>(captures)->comparison(e);});
  options.domain=services.domain;options.testing=true;
  using EvalCaptures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
  options.evaluator=closure<ConstantEvaluator>(EvalCaptures{qualify_native(lease)},[](PlanningOwnerAccess &,const EvalCaptures &captures,const Expr &e){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({})).evaluate_for_folding(e);});
  using ZeroEvaluator=decltype(services.eval_aggregate_on_zero_tuples);
  services.eval_aggregate_on_zero_tuples=closure<ZeroEvaluator>(std::tuple{options.evaluator},[](PlanningOwnerAccess &,const std::tuple<ConstantEvaluator> &captures,const Aggregate &a){return RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(a,std::get<0>(captures));});
 }
 Plan pull(const Plan&p,bool decorrelate=true)const{PullupCorrelatedPredicatesOptions settings;settings.decorrelate_inner_query_enabled=decorrelate;return make<PullupCorrelatedPredicates>(services,settings)->apply(p);}
 Plan rewrite(const Plan&p)const{return make<RewriteCorrelatedScalarSubquery>(options)->apply(p);}
};
class ZeroEvaluationCalls final : public lemo::execution::PlanningHeapObject {
    struct GCArgs {};
    friend struct NodeFactory<ZeroEvaluationCalls>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    ZeroEvaluationCalls(PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    void increment() const { ++calls_; }
    unsigned value() const { return calls_; }
private:
    mutable unsigned calls_ = 0;
};
ConstantEvaluator counted_evaluator(Fixture &f, PlanningBorrow<const ZeroEvaluationCalls> calls) {
    using Captures = std::tuple<ConstantEvaluator, PlanningBorrow<const ZeroEvaluationCalls>>;
    return closure<ConstantEvaluator>(Captures{f.options.evaluator, calls},
        [](PlanningOwnerAccess &, const Captures &captures, const Expr &expression) {
            std::get<1>(captures)->increment();
            return std::get<0>(captures)(expression);
        });
}
void literal_zero_tuple_values(Fixture &f) {
    auto a = attr("value");
    auto count_function = lemo::bind_native_count(*f.connection, a);
    auto count = make<Alias>(count_function->to_aggregate_expression(), "count_value");
    auto sum = make<Alias>(lemo::bind_native_sum(*f.connection, a)->to_aggregate_expression(), "sum_value");
    auto aggregate = make<Aggregate>(Expression::Children{}, Names{count, sum}, relation({a}));
    auto calls = make<ZeroEvaluationCalls>();
    const auto values = RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(*aggregate, counted_evaluator(f, calls));
    auto count_value = as<Literal>(*values.get(*count->to_attribute()));
    auto sum_value = as<Literal>(*values.get(*sum->to_attribute()));
    auto oracle = f.connection->Query("SELECT count(v), sum(v) FROM (SELECT CAST(NULL AS INTEGER) AS v WHERE FALSE) AS t");
    check(!oracle->HasError(), "native empty-input reference query succeeds");
    auto oracle_batch = oracle->Fetch();
    check(oracle_batch && oracle_batch->size() == 1, "native aggregate reference returns one row");
    check(count_value->value() == oracle_batch->GetValue(0, 0), "COUNT default agrees with actual native empty input");
    check(count_value == count_function->default_result(), "existing native default Literal is returned by identity");
    check(sum_value->value().IsNull() && oracle_batch->GetValue(1, 0).IsNull() &&
        sum_value->data_type() == oracle_batch->GetValue(1, 0).type(), "SUM preserves the native typed NULL default");
    check(same_type_annotations(count_value->type_annotations(), count_function->default_result()->type_annotations()) &&
        same_type_annotations(sum_value->type_annotations(), sum->type_annotations()), "literal defaults retain type annotations");
    check(calls->value() == 0, "literal defaults do not invoke native constant evaluation");
}
void nonliteral_zero_tuple_values(Fixture &f) {
    auto a = attr("value");
    auto count = lemo::bind_native_count(*f.connection, a)->to_aggregate_expression();
    auto addition = lemo::bind_native_binary_arithmetic(*f.connection,
        make<Add>(count, make<Literal>(duckdb::Value::BIGINT(3))));
    auto value = make<Alias>(addition, "value");
    auto aggregate = make<Aggregate>(Expression::Children{}, Names{value}, relation({a}));
    auto calls = make<ZeroEvaluationCalls>();
    const auto values = RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(*aggregate, counted_evaluator(f, calls));
    check(as<Literal>(*values.get(*value->to_attribute()))->value() == duckdb::Value::BIGINT(3),
        "COUNT plus three is computed by the real native evaluator");
    check(calls->value() == 1, "nonliteral empty-input expression still enters native computation");
}
void zero_tuple_native_error(Fixture &f) {
    auto cast = lemo::CatalystExpressionCompiler(*f.connection, AttributeSeq({})).bind_cast(
        make<Cast>(make<Literal>(duckdb::Value("invalid_integer")), duckdb::LogicalType::INTEGER, CastMode::Native));
    auto value = make<Alias>(cast, "invalid_value");
    auto aggregate = make<Aggregate>(Expression::Children{}, Names{value}, relation({attr("value")}));
    auto calls = make<ZeroEvaluationCalls>();
    rejects<duckdb::Exception>([&] {
        RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(*aggregate, counted_evaluator(f, calls));
    }, "actual native conversion error remains visible");
    check(calls->value() == 1, "failing nonliteral expression reaches the real evaluator");
}
void zero_tuple_stale_binding(Fixture &f) {
    auto count = lemo::bind_native_count(*f.connection, attr("value"));
    auto stale = as<AggregateFunction>(count->with_new_children({make<Literal>(duckdb::Value("changed_type"))}));
    check(!stale->resolved(), "changed argument type invalidates the analyzed aggregate binding");
    auto aggregate = make<Aggregate>(Expression::Children{}, Names{make<Alias>(stale->to_aggregate_expression(), "stale")},
        relation({attr("value")}));
    auto calls = make<ZeroEvaluationCalls>();
    rejects<std::invalid_argument>([&] {
        RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(*aggregate, counted_evaluator(f, calls));
    }, "aggregate binding refusal precedes any literal default shortcut");
    check(calls->value() == 0, "stale binding is rejected before evaluation");
}
void filter_zero_tuple_condition(Fixture &f, int mode) {
    auto x = attr("outer_key"), a = attr("inner_value");
    auto input = relation({x});
    auto filtered = make<Filter>(eq(a, make<OuterReference>(x), f.services), relation({a}));
    auto count = make<Alias>(lemo::bind_native_count(*f.connection, a)->to_aggregate_expression(), "count_value");
    auto aggregate = make<Aggregate>(Expression::Children{}, Names{count}, filtered);
    Expr condition;
    if (mode == 0) condition = f.services.domain.bind_comparison(
        make<GreaterThanOrEqual>(count->to_attribute(), make<Literal>(duckdb::Value::BIGINT(0))));
    else if (mode == 1) condition = gt(count->to_attribute(), make<Literal>(duckdb::Value::BIGINT(0)), f.services);
    else if (mode == 2) condition = f.services.domain.bind_comparison(
        make<EqualTo>(count->to_attribute(), make<Literal>(duckdb::Value(duckdb::LogicalType::BIGINT))));
    else if (mode == 3) condition = lemo::CatalystExpressionCompiler(*f.connection, AttributeSeq({})).bind_cast(
        make<Cast>(make<Literal>(duckdb::Value("not_a_boolean")), duckdb::LogicalType::BOOLEAN, CastMode::Native));
    else if (mode == 4) condition = make<IsNull>(make<Rand>(make<Literal>(duckdb::Value::BIGINT(7))));
    else if (mode == 5) condition = lit(1);
    else condition = make<Literal>(mode == 8 ? duckdb::Value(duckdb::LogicalType::BOOLEAN) : duckdb::Value::BOOLEAN(mode == 6));
    auto having = make<Filter>(condition, aggregate);
    Plan prepared;
    if (mode == 5) {
        // Deliberately malformed consumer input: bypass the producer's Boolean
        // admission so this rule's retained result-type check is exercised.
        auto subquery = make<ScalarSubquery>(having, Expression::Children{x}, ExprId::new_expr_id(),
            Expression::Children{}, nullptr, true, false);
        prepared = host(subquery, input);
    } else {
        // Exercise this rule's zero-tuple handling before DecorrelateInnerQuery
        // performs its own COUNT correction.
        prepared = f.pull(host(scalar(having, x), input), false);
    }
    auto calls = make<ZeroEvaluationCalls>();
    auto options = f.options;
    options.evaluator = counted_evaluator(f, calls);
    auto rule = make<RewriteCorrelatedScalarSubquery>(options);
    if (mode == 3) {
        rejects<duckdb::Exception>([&] { rule->apply(prepared); }, "first native condition error propagates");
    } else if (mode == 5) {
        bool rejected = false;
        try { rule->apply(prepared); }
        catch (const std::logic_error &error) {
            if (std::string(error.what()) != "scalar empty-input filter must evaluate to native BOOLEAN") throw;
            rejected = true;
        }
        check(rejected, "non-Boolean evaluated condition is rejected at the consumer");
    } else {
        auto result = as<Project>(rule->apply(prepared));
        no_scalar(result);
        check(result->output()[0]->expr_id() == prepared->output()[0]->expr_id(), "Filter handling retains public output identity");
        auto field = as<Project>(result->child())->project_list().back();
        if (mode == 1 || mode == 2 || mode == 7 || mode == 8) {
            check(bool(planning_cast<const Attribute>(field)), "false or NULL empty-input condition needs no COUNT correction");
            check(joins(result).at(0)->right()->exists([](const Plan &p) { return bool(planning_cast<const Filter>(p)); }),
                "false or NULL HAVING remains on the joined subquery");
        } else {
            auto correction = as<CaseWhen>(as<Alias>(field)->child());
            auto empty_value = correction->branches()[0].second;
            if (mode == 0 || mode == 6) check(as<Literal>(empty_value)->value() == duckdb::Value::BIGINT(0),
                "true empty-input condition retains the native COUNT default");
            else {
                auto deferred = as<If>(empty_value);
                check(bool(planning_cast<const Rand>(as<IsNull>(deferred->predicate())->child())),
                    "nonfoldable condition is retained symbolically rather than evaluated");
                check(as<Literal>(deferred->true_value())->value() == duckdb::Value::BIGINT(0) &&
                    as<Literal>(deferred->false_value())->value().IsNull(), "deferred condition preserves value and NULL branches");
            }
        }
    }
    if (calls->value() != (mode >= 4 ? 0u : 1u))
        throw std::runtime_error("Filter native evaluator calls: mode=" + std::to_string(mode) +
            " actual=" + std::to_string(calls->value()));
}
void project_zero_tuple_value(Fixture &f, int mode) {
    auto x = attr("outer_key"), a = attr("inner_value");
    auto input = relation({x});
    auto filtered = make<Filter>(eq(a, make<OuterReference>(x), f.services), relation({a}));
    auto count_function = lemo::bind_native_count(*f.connection, a);
    auto count = make<Alias>(count_function->to_aggregate_expression(), "count_value");
    auto sum = make<Alias>(lemo::bind_native_sum(*f.connection, a)->to_aggregate_expression(), "sum_value");
    auto value = mode == 6 ? sum : count;
    Plan aggregate = make<Aggregate>(Expression::Children{}, Names{value}, filtered);
    Expr expression = value->to_attribute();
    if (mode == 2) expression = lemo::bind_native_binary_arithmetic(*f.connection,
        make<Add>(expression, make<Literal>(duckdb::Value::BIGINT(3))));
    else if (mode == 3) expression = lemo::CatalystExpressionCompiler(*f.connection, AttributeSeq({})).bind_cast(
        make<Cast>(expression, duckdb::LogicalType::DOUBLE, CastMode::Native));
    else if (mode == 4) expression = lemo::CatalystExpressionCompiler(*f.connection, AttributeSeq({})).bind_cast(
        make<Cast>(make<Literal>(duckdb::Value("invalid_integer")), duckdb::LogicalType::INTEGER, CastMode::Native));
    else if (mode == 5) expression = make<Rand>(make<Literal>(duckdb::Value::BIGINT(7)));
    Names fields;
    if (mode == 0) fields.push_back(value->to_attribute());
    else fields.push_back(make<Alias>(expression, "projected_value"));
    Plan projected = make<Project>(fields, aggregate);
    if (mode >= 1 && mode <= 4) {
        auto first = make<Alias>(projected->output()[0], "forwarded_once");
        projected = make<Project>(Names{first}, projected);
        projected = make<Project>(Names{make<Alias>(first->to_attribute(), "forwarded_twice")}, projected);
    }
    // Retain the uncorrected aggregate for this rule's Project forwarding path.
    auto prepared = f.pull(host(scalar(projected, x), input), false);
    auto calls = make<ZeroEvaluationCalls>();
    auto options = f.options;
    options.evaluator = counted_evaluator(f, calls);
    auto rule = make<RewriteCorrelatedScalarSubquery>(options);
    if (mode == 4) {
        rejects<duckdb::Exception>([&] { rule->apply(prepared); }, "new Project conversion still exposes its native execution error");
    } else {
        auto result = as<Project>(rule->apply(prepared));
        no_scalar(result);
        check(result->output()[0]->expr_id() == prepared->output()[0]->expr_id(), "forwarding retains public output identity");
        auto field = as<Project>(result->child())->project_list().back();
        if (mode == 6) {
            check(bool(planning_cast<const Attribute>(field)), "forwarded NULL SUM needs no COUNT correction");
            check(result->output()[0]->data_type() == sum->data_type() &&
                same_type_annotations(result->output()[0]->type_annotations(), sum->type_annotations()),
                "SUM forwarding preserves native type and annotations");
        } else {
            auto empty = as<If>(as<Alias>(field)->child())->true_value();
            if (mode == 5) check(bool(planning_cast<const Rand>(as<Alias>(empty)->child())),
                "nonfoldable projection remains symbolic");
            else {
                const auto expected = mode == 3 ? duckdb::Value::DOUBLE(0) : duckdb::Value::BIGINT(mode == 2 ? 3 : 0);
                auto literal = as<Literal>(empty);
                check(literal->data_type() == expected.type() && literal->value() == expected,
                    "forwarding retains prepared values and real arithmetic/Cast results");
                if (mode <= 1) check(literal == count_function->default_result() &&
                    same_type_annotations(literal->type_annotations(), count_function->default_result()->type_annotations()),
                    "direct and renamed projections preserve the prepared Literal identity and annotations");
            }
        }
    }
    check(calls->value() == (mode >= 2 && mode <= 4 ? 1u : 0u),
        "only a newly computed projection enters the native evaluator");
}
void generic_zero_tuple_forwarding(Fixture &f) {
    auto x = attr("outer_key"), a = attr("inner_value");
    auto input = relation({x});
    auto inner = make<Project>(Names{make<Alias>(make<OuterReference>(x), "outer_value")}, relation({a}));
    auto prepared = f.pull(host(scalar(inner, x), input));
    auto calls = make<ZeroEvaluationCalls>();
    auto options = f.options;
    options.evaluator = counted_evaluator(f, calls);
    auto result = make<RewriteCorrelatedScalarSubquery>(options)->apply(prepared);
    no_scalar(result);
    check(joins(result).size() >= 2, "domain restoration exercises the generic Join zero-input branch");
    check(result->output()[0]->expr_id() == prepared->output()[0]->expr_id() &&
        result->output()[0]->data_type() == duckdb::LogicalType::INTEGER, "generic forwarding retains public identity and type");
    check(calls->value() == 0, "generic Join and Project forward prepared NULL bindings without computation");
}
void single_and_duplicates(Fixture&f){
 auto x=attr("x"),a=attr("a");auto input=relation({x});auto inner=make<Project>(Names{a},make<Filter>(eq(a,make<OuterReference>(x),f.services),relation({a})));
 auto hint=std::make_shared<HintInfo>(HintInfo{BROADCAST});auto s=scalar(inner,x,hint);auto original=host(s,input);
 auto result=f.rewrite(f.pull(original));no_scalar(result);auto j=joins(result);
 check(j.size()==1&&dynamic_cast<const LeftSingle*>([&]{const auto local=j.at(0)->join_type();return local?&*local:nullptr;}()),"unknown scalar cardinality consumes LEFT_SINGLE annotation");
 check(j.at(0)->hint().right_hint==std::optional<HintInfo>(*hint)&&!j.at(0)->hint().left_hint,"scalar hint is right-side only");
 check(result->output().at(0)->expr_id()==original->output().at(0)->expr_id()&&result->output().at(0)->nullable(),"public scalar alias identity and nullable result retained");
 check(f.rewrite(result)==result,"already lowered scalar rule returns identity");
 auto repeated=make<Project>(Names{make<Alias>(s,"one"),make<Alias>(s,"two")},input);
 auto pulled=f.pull(repeated);check(joins(f.rewrite(pulled)).size()==1,"same original scalar result reused rather than second join");
 auto uncorrelated=host(make<ScalarSubquery>(inner),input);check(f.rewrite(uncorrelated)==uncorrelated,"uncorrelated scalar retained for its own physical consumer");
 auto unknown=host(s,input);rejects<std::logic_error>([&]{f.rewrite(unknown);},"testing mode requires Pullup count-bug annotation");
}
void duplicate_identity_and_hosts(Fixture &f) {
 auto x=attr("x"),a=attr("a");auto input=relation({x});
 auto filtered=make<Filter>(eq(a,make<OuterReference>(x),f.services),relation({a}));
 auto first=make<Alias>(a,"same_name"),second=make<Alias>(a,"same_name");
 auto left=scalar(make<Project>(Names{first},filtered),x);
 auto right=scalar(make<Project>(Names{second},filtered),x);
 auto independent=make<Project>(Names{make<Alias>(left,"one"),make<Alias>(right,"two")},input);
 auto separate=f.rewrite(f.pull(independent));no_scalar(separate);
 auto separate_joins=joins(separate);
 check(separate_joins.size()==2,"equal labels and SQL structure do not merge distinct result identities");
 for(const auto &j:separate_joins)check(bool(planning_cast<const LeftSingle>(j->join_type())),"independent unknown-cardinality results retain their single-row check");
 auto outputs=as<Project>(separate)->project_list();
 check(as<Attribute>(as<Alias>(outputs[0])->child())->expr_id()!=as<Attribute>(as<Alias>(outputs[1])->child())->expr_id(),"independent outputs retain distinct result identities");
 auto condition=eq(left,left,f.services);
 auto filter=make<Filter>(condition,input);auto rewritten_filter=f.rewrite(f.pull(filter));no_scalar(rewritten_filter);
 check(joins(rewritten_filter).size()==1&&rewritten_filter->same_output(*filter),"Filter reuses matching result and preserves its public output");
 auto aggregate=make<Aggregate>(Expression::Children{left},Names{make<Alias>(left,"one"),make<Alias>(left,"two")},input);
 auto rewritten_aggregate=f.rewrite(f.pull(aggregate));no_scalar(rewritten_aggregate);
 check(joins(rewritten_aggregate).size()==1&&rewritten_aggregate->output()[0]->expr_id()==aggregate->output()[0]->expr_id()&&rewritten_aggregate->output()[1]->expr_id()==aggregate->output()[1]->expr_id(),"Aggregate repeated result keeps one join and both public aliases");
}
void repeated_count_and_having_outputs(Fixture &f) {
 auto x=attr("x"),a=attr("a");auto input=relation({x});
 auto filtered=make<Filter>(eq(a,make<OuterReference>(x),f.services),relation({a}));
 auto count=make<Alias>(lemo::bind_native_count(*f.connection,a)->to_aggregate_expression(),"cnt");
 auto aggregate=make<Aggregate>(Expression::Children{},Names{count},filtered);
 auto having=make<Filter>(gt(count->to_attribute(),make<Literal>(duckdb::Value::BIGINT(0)),f.services),aggregate);
 for(const auto &inner:std::vector<Plan>{aggregate,having})for(bool decorrelate:{true,false}) {
  auto sub=scalar(inner,x);auto source=make<Project>(Names{make<Alias>(sub,"one"),make<Alias>(sub,"two")},input);
  auto result=f.rewrite(f.pull(source,decorrelate));no_scalar(result);
  auto fields=as<Project>(result)->project_list();
  auto one=as<Attribute>(as<Alias>(fields[0])->child()),two=as<Attribute>(as<Alias>(fields[1])->child());
  check(one->expr_id()==two->expr_id(),"repeated COUNT/HAVING references use the same corrected result mapping");
  check(result->output()[0]->expr_id()==source->output()[0]->expr_id()&&result->output()[1]->expr_id()==source->output()[1]->expr_id(),"COUNT correction preserves both public alias identities");
  check(result->input_set().contains(*one)&&!result->exists([](const Plan &p){return bool(planning_cast<const DomainJoin>(p));}),"corrected repeated outputs are in scope and every domain is lowered");
 }
}
void count_project_filter(Fixture&f){
 auto x=attr("x"),a=attr("a");auto input=relation({x});auto filter=make<Filter>(eq(a,make<OuterReference>(x),f.services),relation({a}));
 auto count=make<Alias>(lemo::bind_native_count(*f.connection,a)->to_aggregate_expression(),"cnt");auto aggregate=make<Aggregate>(Expression::Children{},Names{count},filter);
 auto s=scalar(aggregate,x);auto h=host(s,input);auto result=as<Project>(f.rewrite(f.pull(h)));no_scalar(result);
 auto correction=as<Project>(result->child());auto corrected=as<Alias>(correction->project_list().back());auto choice=as<If>(corrected->child());
 check(as<Literal>(choice->true_value())->value()==duckdb::Value::BIGINT(0),"COUNT unmatched default comes from native aggregate result");
 auto alias=as<Alias>(result->project_list()[0]);check(as<Attribute>(alias->child())->expr_id()==corrected->expr_id()&&corrected->expr_id()!=count->expr_id(),"fresh COUNT result mapping reaches host expression");
 auto j=joins(result);check(j.size()==1&&dynamic_cast<const LeftOuter*>([&]{const auto local=j.at(0)->join_type();return local?&*local:nullptr;}()),"scalar global COUNT uses LEFT_OUTER with correction");
 auto filtered=make<Filter>(gt(s,make<Literal>(duckdb::Value::BIGINT(0)),f.services),input);
 auto filtered_result=as<Project>(f.rewrite(f.pull(filtered)));check(filtered_result->output().size()==1&&filtered_result->output().at(0)->expr_id()==x->expr_id(),"Filter rewrite restores original public columns");
 check(as<Filter>(filtered_result->child())->condition()->references().size()==1,"Filter references updated corrected scalar result");
 auto sum=make<Alias>(lemo::bind_native_sum(*f.connection,a)->to_aggregate_expression(),"sum");
 auto sum_result=f.rewrite(f.pull(host(scalar(make<Aggregate>(Expression::Children{},Names{sum},filter),x),input)));
 auto sum_projection=as<Project>(as<Project>(sum_result)->child());check(bool(planning_cast<const Attribute>(sum_projection->project_list().back())),"NULL empty-input SUM needs no COUNT correction expression");
 auto grouped=make<Aggregate>(Expression::Children{a},Names{count},filter);auto grouped_host=host(scalar(grouped,x),input);auto grouped_pulled=f.pull(grouped_host);
 auto grouped_result=f.rewrite(grouped_pulled);check(bool(planning_cast<const Attribute>(as<Project>(as<Project>(grouped_result)->child())->project_list().back())),"grouped COUNT annotation suppresses incorrect empty-default correction");

}
void having_and_wrappers(Fixture&f){
 auto x=attr("x"),a=attr("a");auto input=relation({x});auto filtered=make<Filter>(eq(a,make<OuterReference>(x),f.services),relation({a}));
 auto count=make<Alias>(lemo::bind_native_count(*f.connection,a)->to_aggregate_expression(),"cnt");auto aggregate=make<Aggregate>(Expression::Children{},Names{count},filtered);
 auto condition=f.services.domain.bind_comparison(make<GreaterThanOrEqual>(count->to_attribute(),make<Literal>(duckdb::Value::BIGINT(0))));
 auto having=make<Filter>(condition,aggregate);auto projected=make<Project>(Names{count->to_attribute()},having);auto aliased=make<SubqueryAlias>("sq",projected);
 auto source=host(scalar(aliased,x),input);auto result=f.rewrite(f.pull(source,false));no_scalar(result);
 auto correction=as<Project>(as<Project>(result)->child());auto expression=as<CaseWhen>(as<Alias>(correction->project_list().back())->child());
 check(expression->branches().size()==2&&bool(planning_cast<const IsNull>(expression->branches().at(0).first))&&
       as<Not>(expression->branches().at(1).first)->child()->semantic_equals(*condition),"HAVING moved to ordered marker/NOT(HAVING) CASE");
 check(as<Literal>(expression->branches().at(1).second)->value().IsNull()&&expression->branches().at(1).second->data_type()==count->data_type(),"HAVING failure emits typed NULL");
 auto right=joins(result).at(0)->right();check(!right->exists([](const Plan&p){return bool(planning_cast<const Filter>(p));}),"original HAVING removed from right side of join");
 check(right->exists([](const Plan&p){return bool(planning_cast<const SubqueryAlias>(p));}),"top alias preserved while rebuilding HAVING inputs");
 auto false_having=make<Filter>(gt(count->to_attribute(),make<Literal>(duckdb::Value::BIGINT(0)),f.services),aggregate);
 auto false_result=f.rewrite(f.pull(host(scalar(false_having,x),input),false));
 check(joins(false_result).at(0)->right()->exists([](const Plan&p){return bool(planning_cast<const Filter>(p));}),"empty-input HAVING false keeps original filtered subquery without correction");
 auto null_having=make<Filter>(make<Literal>(duckdb::Value(duckdb::LogicalType::BOOLEAN)),aggregate);
 auto null_result=f.rewrite(f.pull(host(scalar(null_having,x),input),false));check(joins(null_result).at(0)->right()->exists([](const Plan&p){return bool(planning_cast<const Filter>(p));}),"native NULL HAVING is false on empty input");
 auto addition=lemo::bind_native_binary_arithmetic(*f.connection,make<Add>(count->to_attribute(),make<Literal>(duckdb::Value::BIGINT(3))));
 auto plus=make<Alias>(addition,"plus");auto higher=make<Project>(Names{plus},aggregate);
 auto default_plus=f.rewrite(f.pull(host(scalar(higher,x),input),false));auto corrected=as<If>(as<Alias>(as<Project>(as<Project>(default_plus)->child())->project_list().back())->child());
 check(as<Literal>(corrected->true_value())->value()==duckdb::Value::BIGINT(3),"Project above COUNT evaluates empty result using actual native addition");
}
// Fixed Spark subquery.scala: handleCountBugInDecorrelate and SPARK-15370.
void current_having_count_path(Fixture &f) {
 auto x=attr("x"),a=attr("a");auto input=relation({x});
 auto filtered=make<Filter>(eq(a,make<OuterReference>(x),f.services),relation({a}));
 auto count=make<Alias>(lemo::bind_native_count(*f.connection,a)->to_aggregate_expression(),"cnt");
 auto aggregate=make<Aggregate>(Expression::Children{},Names{count},filtered);
 auto having=make<Filter>(gt(count->to_attribute(),make<Literal>(duckdb::Value::BIGINT(0)),f.services),aggregate);
 auto source=host(scalar(having,x),input);
 auto pulled=f.pull(source);
 auto expression=as<ScalarSubquery>(as<Alias>(as<Project>(pulled)->project_list()[0])->child());
 check(expression->may_have_count_bug()==std::optional<bool>(false),"default HAVING COUNT is repaired in decorrelation");
 check(f.pull(pulled)->fast_equals(*pulled),"current COUNT annotation and domain identity survive repeat pullup");
 auto result=f.rewrite(pulled);no_scalar(result);
 check(!result->exists([](const Plan &p){return bool(planning_cast<const DomainJoin>(p));}),"final scalar rewrite consumes COUNT domains");
 check(!SubExprUtils::has_outer_references(*result),"current HAVING rewrite leaves no outer references");
 unsigned defaults=0;
 result->foreach([&](const Plan &p){for(const auto &e:p->expressions())e->foreach([&](const Expr &n){
  const auto choice=planning_cast<const If>(n);if(!choice)return;
  const auto zero=planning_cast<const Literal>(choice->true_value());
  if(zero&&zero->value()==duckdb::Value::BIGINT(0)&&planning_cast<const IsNull>(choice->predicate()))++defaults;
 });});
 check(defaults==1,"COUNT empty-input zero is repaired once, without a second scalar correction");
}
void aggregate_host_and_failures(Fixture&f){
 auto x=attr("x"),a=attr("a");auto input=relation({x});auto filtered=make<Filter>(eq(a,make<OuterReference>(x),f.services),relation({a}));
 auto sum=make<Alias>(lemo::bind_native_sum(*f.connection,a)->to_aggregate_expression(),"sum");auto inner=make<Aggregate>(Expression::Children{},Names{sum},filtered);auto s=scalar(inner,x);
 auto outer=make<Aggregate>(Expression::Children{s},Names{make<Alias>(s,"grouped_scalar")},input);
 auto result=as<Aggregate>(f.rewrite(f.pull(outer)));no_scalar(result);check(bool(planning_cast<const Attribute>(result->grouping_expressions().at(0)))&&joins(result).size()==1,"Aggregate host replaces whole scalar grouping and result");
 ScalarSubqueryRewriteOptions empty;rejects<std::invalid_argument>([&]{make<RewriteCorrelatedScalarSubquery>(empty);},"native evaluator dependency mandatory");rejects<std::invalid_argument>([&]{f.rewrite(nullptr);},"null plan rejected");
 auto cast=lemo::CatalystExpressionCompiler(*f.connection,AttributeSeq({})).bind_cast(make<Cast>(make<Literal>(duckdb::Value("invalid_integer")),duckdb::LogicalType::INTEGER,CastMode::Native));
 auto bad=make<Alias>(cast,"bad");auto invalid=make<Aggregate>(Expression::Children{},Names{bad},relation({a}));
 auto preannotated=make<ScalarSubquery>(invalid,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{},nullptr,true,false);
 rejects<duckdb::Exception>([&]{f.rewrite(host(preannotated,input));},"actual native error during empty-input evaluation propagates");
}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    static_assert(!std::is_abstract_v<RewriteCorrelatedScalarSubquery>);
    duckdb::DuckDB db(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(db));
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        Fixture fixture(lease);
        scenario(fixture);
    });
}
} // namespace

TEST(ScalarSubqueryRewrite, CurrentHavingCountPath) {
    with_fixture([](Fixture &f) { current_having_count_path(f); });
}

TEST(ScalarSubqueryRewrite, DuplicateIdentityAndHosts) {
    with_fixture([](auto &f) { duplicate_identity_and_hosts(f); });
}

TEST(ScalarSubqueryRewrite, RepeatedCountAndHavingOutputs) {
    with_fixture([](auto &f) { repeated_count_and_having_outputs(f); });
}

TEST(ScalarSubqueryRewrite, SingleAndDuplicates) {
    with_fixture([](auto &fixture) { single_and_duplicates(fixture); });
}

TEST(ScalarSubqueryRewrite, CountProjectFilter) {
    with_fixture([](auto &fixture) { count_project_filter(fixture); });
}

TEST(ScalarSubqueryRewrite, HavingAndWrappers) {
    with_fixture([](auto &fixture) { having_and_wrappers(fixture); });
}

TEST(ScalarSubqueryRewrite, AggregateHostAndFailures) {
    with_fixture([](auto &fixture) { aggregate_host_and_failures(fixture); });
}

TEST(ScalarSubqueryRewrite, LiteralZeroTupleValues) {
    with_fixture([](auto &fixture) { literal_zero_tuple_values(fixture); });
}
TEST(ScalarSubqueryRewrite, NonLiteralZeroTupleValues) {
    with_fixture([](auto &fixture) { nonliteral_zero_tuple_values(fixture); });
}
TEST(ScalarSubqueryRewrite, ZeroTupleNativeError) {
    with_fixture([](auto &fixture) { zero_tuple_native_error(fixture); });
}
TEST(ScalarSubqueryRewrite, ZeroTupleNullKeepsNestedAnnotations) {
    with_fixture([](auto &) {
        const auto type = duckdb::LogicalType::LIST(duckdb::LogicalType::DECIMAL(17, 4));
        const auto column = make<AttributeReference>("items", type, false)->with_type_annotations(
            TypeAnnotations::collection(type, false));
        const auto alias = make<Alias>(column, "group_items");
        const auto aggregate = make<Aggregate>(Expression::Children{column}, Names{column, alias}, relation({column}));
        const auto values = RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(*aggregate, {});
        for (const auto &field : aggregate->output()) {
            const auto value = values.get(*field);
            ASSERT_TRUE(value);
            const auto literal = as<Literal>(*value);
            EXPECT_TRUE(literal->value().IsNull());
            EXPECT_TRUE(literal->same_annotated_type(*column));
        }
    });
}

TEST(ScalarSubqueryRewrite, ZeroTupleRejectsWrongNativeResultType) {
    with_fixture([](auto &f) {
        const auto a = attr("value");
        const auto count = lemo::bind_native_count(*f.connection, a)->to_aggregate_expression();
        const auto addition = lemo::bind_native_binary_arithmetic(*f.connection,
            make<Add>(count, make<Literal>(duckdb::Value::BIGINT(3))));
        const auto aggregate = make<Aggregate>(Expression::Children{}, Names{make<Alias>(addition, "n")}, relation({a}));
        const auto wrong = closure<ConstantEvaluator>(std::tuple<>{},
            [](PlanningOwnerAccess &, const std::tuple<> &, const Expr &) {
                return ConstantEvaluation::evaluated(duckdb::Value::INTEGER(3));
            });
        EXPECT_THROW(RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(*aggregate, wrong), std::logic_error);
    });
}

TEST(ScalarSubqueryRewrite, ZeroTupleStaleBinding) {
    with_fixture([](auto &fixture) { zero_tuple_stale_binding(fixture); });
}

class FilterZeroTupleCondition : public testing::TestWithParam<int> {};
TEST_P(FilterZeroTupleCondition, ConsumesBindingResult) {
    const auto mode = GetParam();
    with_fixture([&](auto &fixture) { filter_zero_tuple_condition(fixture, mode); });
}
INSTANTIATE_TEST_SUITE_P(Conditions, FilterZeroTupleCondition, testing::Values(0, 1, 2, 3, 4, 5, 6, 7, 8),
    ([](const testing::TestParamInfo<int> &info) {
        const std::string names[] = {"True", "False", "Null", "NativeError", "NonFoldable", "NonBoolean", "LiteralTrue", "LiteralFalse", "LiteralNull"};
        return names[info.param];
    }));

class ProjectZeroTupleValue : public testing::TestWithParam<int> {};
TEST_P(ProjectZeroTupleValue, ForwardsPreparedValues) {
    const auto mode = GetParam();
    with_fixture([&](auto &fixture) { project_zero_tuple_value(fixture, mode); });
}
INSTANTIATE_TEST_SUITE_P(Projections, ProjectZeroTupleValue, testing::Values(0, 1, 2, 3, 4, 5, 6),
    ([](const testing::TestParamInfo<int> &info) {
        const std::string names[] = {"Direct", "Aliases", "Arithmetic", "Cast", "NativeError", "NonFoldable", "TypedNull"};
        return names[info.param];
    }));
TEST(ScalarSubqueryRewrite, GenericZeroTupleForwarding) {
    with_fixture([](auto &fixture) { generic_zero_tuple_forwarding(fixture); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
