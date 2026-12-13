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
#include "lemo/catalyst/optimizer/correlated_subquery_error.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/optimizer/pullup_correlated_predicates.hpp"
#include "lemo/catalyst/optimizer/rewrite_lateral_subquery.hpp"
#include "lemo/catalyst/optimizer/rewrite_correlated_scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/domain_join.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/plans/logical/v2_commands.hpp"
#include "lemo/catalyst/expressions/sub_expr_utils.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/list_query.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_set_operations.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args>auto make(Args&&... args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto planning_cast(const PlanningBorrow<U> &value){auto access=CurrentAccess::get();return access.template cast<T>(value);}
template<class Callback,class Captures,class Fn>Callback closure(const Captures &captures,Fn fn){auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
using Plan=LogicalPlan::Ptr;using Expr=Expression::Ptr;using Names=Project::ProjectList;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class T,class U>auto as(const PlanningBorrow<const U>&p){auto r=planning_cast<const T>(p);check(bool(r),"unexpected subquery rewrite shape");return r;}
template<class Error=std::invalid_argument,class F>void rejects(F f,const char*m){bool bad=false;try{f();}catch(const Error&){bad=true;}check(bad,m);}
auto attr(const std::string&n){return make<AttributeReference>(n,duckdb::LogicalType::INTEGER,true);}
auto lit(int n){return make<Literal>(duckdb::Value::INTEGER(n));}
// Planning facts only: an analyzed relation without a maxRows proof or data.
class UnknownRows final:public LeafNode {
 using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
 struct GCArgs{PreparedOrigin origin;LeafLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredOutput,bool>fields;};friend struct NodeFactory<UnknownRows>;
 static GCArgs prepare(PlanningOwnerAccess &access,Attributes output,bool fail_max=false){StoredOutput stored;for(const auto &a:output)stored.push_back(access.member(a));return {capture_origin(),prepare_children(access,{}),{std::move(stored),fail_max}};}
public:
 UnknownRows(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
 void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
 std::optional<int64_t>max_rows()const override{if(fields_.get<1>())throw std::runtime_error("cardinality proof must not be recomputed");return {};}
 Attributes output()const override{auto access=CurrentAccess::get();Attributes output;for(const auto &a:fields_.get<0>())output.push_back(access.local(a));return output;}
 std::string node_name()const override{return "UnknownRowsMetadataFixture";}
 std::string arg_string(int32_t)const override{return {};}
 std::string code_arguments()const override{return {};}
 JsonFields json_fields()const override{return {};}
protected:
 Expressions expression_arguments()const override{const auto a=output();return {a.begin(),a.end()};}
 Ptr copy_with_expressions(Expressions expressions)const override{Attributes attrs;for(const auto &e:expressions){auto a=planning_cast<const Attribute>(e);if(!a)throw std::logic_error("attribute required");attrs.push_back(a);}return make<UnknownRows>(std::move(attrs),fields_.get<1>());}
 Ptr copy_with_children(Children children)const override{if(!children.empty())throw std::logic_error("leaf");return make<UnknownRows>(output(),fields_.get<1>());}
 bool same_parameters(const LogicalPlan &plan)const override{const auto &other=static_cast<const UnknownRows&>(plan);const auto a=output(),b=other.output();if(a.size()!=b.size()||fields_.get<1>()!=other.fields_.get<1>())return false;for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;}
 size_t parameter_hash()const override{size_t h=size_t(fields_.get<1>());for(const auto &a:output())h^=a->hash_code();return h;}
private:PlanningFields<StoredOutput,bool>fields_;
};
auto relation(LogicalPlan::Attributes a){return make<UnknownRows>(std::move(a));}
auto outer_ref(const AttributePtr&a){return make<OuterReference>(a);}
Expr eq(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return s.domain.bind_comparison(make<EqualTo>(a,b));}
Expr gt(Expr a,Expr b,const DecorrelateInnerQueryServices&s){return s.domain.bind_comparison(make<GreaterThan>(a,b));}
Plan host(Expr e,Plan input){return make<Project>(Names{make<Alias>(e,"result")},input);}
template<class T>auto subquery(const Plan&p){return as<T>(as<Alias>(as<Project>(p)->project_list()[0])->child());}
void unchanged_fields(const SubqueryExpression<LogicalPlan>&old,const SubqueryExpression<LogicalPlan>&next){check(old.expr_id()==next.expr_id()&&old.hint()==next.hint()&&old.outer_attrs().size()==next.outer_attrs().size(),"subquery identity, hint, outer fields retained");for(size_t i=0;i<old.outer_attrs().size();++i)check(old.outer_attrs()[i]==next.outer_attrs()[i],"outerAttrs retained");}
void expression_families(duckdb::Connection&connection,const DecorrelateInnerQueryServices&s){
 auto x=attr("x"),a=attr("a"),b=attr("b");auto input=relation({x});auto leaf=relation({a,b});
 auto filtered=make<Filter>(make<And>(eq(a,outer_ref(x),s),gt(b,lit(0),s)),leaf);
 auto projected=make<Project>(Names{b},filtered);auto hint=std::make_shared<HintInfo>(HintInfo{BROADCAST});auto pull=make<PullupCorrelatedPredicates>(s);
 auto exists=make<Exists>(projected,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{},hint);
 auto eh=host(exists,input);auto e1=pull->apply(eh);auto ex=subquery<Exists>(e1);unchanged_fields(*exists,*ex);
 check(!SubExprUtils::has_outer_references(*ex->plan())&&ex->join_cond().size()==1&&ex->plan()->output().size()==2,"Exists joins collected and hidden key preserved");
 check(pull->apply(e1)->fast_equals(*e1),"Exists idempotency preserves old conditions");
 auto list=make<ListQuery>(projected,Expression::Children{x},ExprId::new_expr_id(),1,Expression::Children{},hint,true);
 auto lh=host(list,input);auto l1=pull->apply(lh);auto ls=subquery<ListQuery>(l1);unchanged_fields(*list,*ls);
 check(ls->num_cols()==1&&ls->legacy_in_subquery_nullability()&&ls->child_outputs().size()==1&&ls->plan()->output().size()==2,"ListQuery original value column count and legacy mode preserved");
 check(pull->apply(l1)->fast_equals(*l1),"ListQuery idempotency");
 auto in=lemo::CatalystExpressionCompiler(connection,AttributeSeq({})).bind_in_subquery(make<InSubquery>(Expression::Children{x},list,true));
 auto in_host=make<Filter>(in,input);auto in_result=pull->apply(in_host);auto in_expression=as<InSubquery>(as<Filter>(in_result)->condition());
 check(in_result->resolved() && in_expression->binding_matches_input() && in_expression->query()->num_cols()==1,"IN remains resolved and native binding valid when ListQuery adds hidden columns");
 check(pull->apply(in_result)->fast_equals(*in_result),"IN expression idempotency");
 auto scalar=make<ScalarSubquery>(projected,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{},hint);
 auto sh=host(scalar,input);auto s1=pull->apply(sh);auto sq=subquery<ScalarSubquery>(s1);unchanged_fields(*scalar,*sq);
 check(sq->need_single_join()==std::optional<bool>(true)&&sq->may_have_count_bug()==std::optional<bool>(false),"unknown scalar cardinality requires LEFT_SINGLE consumer");
 check(pull->apply(s1)->fast_equals(*s1),"scalar flags and conditions idempotent");
 auto old=make<ScalarSubquery>(projected,Expression::Children{x},scalar->expr_id(),Expression::Children{},hint,true,false);
 auto preserved=subquery<ScalarSubquery>(pull->apply(host(old,input)));check(preserved->may_have_count_bug()==std::optional<bool>(true)&&preserved->need_single_join()==std::optional<bool>(false),"preexisting false/true optional flags never recomputed");
 auto guarded_input=make<UnknownRows>(LogicalPlan::Attributes{a,b},true);
 auto guarded_sub=make<Project>(Names{b},make<Filter>(eq(a,outer_ref(x),s),guarded_input));
 auto saved_flag=make<ScalarSubquery>(guarded_sub,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{},nullptr,false,false);
 check(subquery<ScalarSubquery>(pull->apply(host(saved_flag,input)))->need_single_join()==std::optional<bool>(false),"existing needSingleJoin skips cardinality proof entirely");
 auto no_single=make<PullupCorrelatedPredicates>(s,PullupCorrelatedPredicatesOptions{true,false,false,false,true});
 check(subquery<ScalarSubquery>(no_single->apply(sh))->need_single_join()==std::optional<bool>(false),"single join option honored");
 auto uncorrelated=make<ScalarSubquery>(projected);auto untouched=host(uncorrelated,input);check(pull->apply(untouched)==untouched,"empty outerAttrs does not trigger correlation rewrite");
}
void legacy_and_join_options(const DecorrelateInnerQueryServices&s){
 auto x=attr("x"),a=attr("a"),b=attr("b");auto input=relation({x});auto leaf=relation({a,b});
 auto p=make<Project>(Names{b},make<Filter>(eq(a,outer_ref(x),s),leaf));
 auto exists=make<Exists>(p,Expression::Children{x});auto h=host(exists,input);
 PullupCorrelatedPredicatesOptions options;options.decorrelate_inner_query_enabled=false;auto legacy=make<PullupCorrelatedPredicates>(s,options);
 auto result=subquery<Exists>(legacy->apply(h));check(result->join_cond().size()==1&&result->plan()->output().size()==2&&!SubExprUtils::has_outer_references(*result->plan()),"inner disabled selects real legacy pull-up for Exists");
 check(legacy->apply(legacy->apply(h))->fast_equals(*legacy->apply(h)),"legacy repeat idempotency");
 auto limit=Limit::apply(lit(1),p);auto eh=host(make<Exists>(limit,Expression::Children{x}),input);
 bool limit_error=false;
 try { legacy->apply(eh); }
 catch(const AnalysisException &error) {
  limit_error=error.condition=="UNSUPPORTED_SUBQUERY_EXPRESSION_CATEGORY.ACCESSING_OUTER_QUERY_COLUMN_IS_NOT_ALLOWED" &&
   error.sql_state=="0A000" && !error.parameters.at("treeNode").empty();
 }
 check(limit_error,"legacy correlated Limit retains source analysis identity and plan parameter");
 options.decorrelate_inner_query_enabled=true;options.legacy_exists_in_incorrect_count_handling=true;
 rejects<AnalysisException>([&]{make<PullupCorrelatedPredicates>(s,options)->apply(eh);},"Exists-specific legacy flag selects legacy path independently");
 auto right=relation({attr("r")});auto join=make<Join>(input,right,make<Inner>(),exists);
 options={};options.decorrelate_predicate_subqueries_in_join_condition=false;
 check(make<PullupCorrelatedPredicates>(s,options)->apply(join)==join,"join-host option disables rewrite, no fallthrough via other cases");
 auto rewritten=as<Join>(make<PullupCorrelatedPredicates>(s)->apply(join));check(as<Exists>(rewritten->condition().value())->join_cond().size()==1,"enabled Join host rewrites correlated predicate");
}
void aggregate_flags(duckdb::Connection&connection,const DecorrelateInnerQueryServices&s){
 auto x=attr("x"),a=attr("a");auto input=relation({x});auto filtered=make<Filter>(eq(a,outer_ref(x),s),relation({a}));
 auto count=make<Alias>(lemo::bind_native_count(connection,a)->to_aggregate_expression(),"count");
 auto aggregate=make<Aggregate>(Expression::Children{},Names{count},filtered);
 auto scalar=make<ScalarSubquery>(aggregate,Expression::Children{x});auto h=host(scalar,input);auto pull=make<PullupCorrelatedPredicates>(s);
 auto first=subquery<ScalarSubquery>(pull->apply(h));check(first->may_have_count_bug()==std::optional<bool>(true)&&first->need_single_join()==std::optional<bool>(false),"top-level global aggregate leaves COUNT correction for scalar consumer and proves one row");
 check(pull->apply(pull->apply(h))->fast_equals(*pull->apply(h)),"COUNT flag preserved after decorrelation adds GROUP BY");
 auto wrapped=make<Project>(Names{count->to_attribute()},aggregate);auto corrected=subquery<ScalarSubquery>(pull->apply(host(make<ScalarSubquery>(wrapped,Expression::Children{x}),input)));
 check(corrected->may_have_count_bug()==std::optional<bool>(false),"wrapped COUNT aggregate handled inside decorrelation");
 check(corrected->plan()->exists([](const Plan&p){const auto d=planning_cast<const DomainJoin>(p);return d&&dynamic_cast<const LeftOuter*>([&]{const auto local=d->join_type();return local?&*local:nullptr;}());}),"COUNT marker domain retained for later lowering");
 auto grouped=make<Aggregate>(Expression::Children{a},Names{count},filtered);
 auto guaranteed=subquery<ScalarSubquery>(pull->apply(host(make<ScalarSubquery>(grouped,Expression::Children{x}),input)));
 check(guaranteed->need_single_join()==std::optional<bool>(false),"grouping equivalent to correlated key proves scalar cardinality");
 auto b=attr("b");auto independent=make<Aggregate>(Expression::Children{b},Names{count},make<Filter>(eq(a,outer_ref(x),s),relation({a,b})));
 auto unproved=subquery<ScalarSubquery>(pull->apply(host(make<ScalarSubquery>(independent,Expression::Children{x}),input)));
 check(unproved->need_single_join()==std::optional<bool>(true),"independent grouping key retains multiple-row protection");
 auto alias=make<SubqueryAlias>("sq",aggregate);auto split=RewriteCorrelatedScalarSubquery::split_subquery(make<Project>(Names{count->to_attribute()},alias));
 check(split.top_part.size()==2&&split.aggregate==aggregate&&!split.having,"splitSubquery peels only Project and alias");
 auto having=make<Filter>(s.domain.bind_comparison(make<GreaterThan>(count->to_attribute(),make<Literal>(duckdb::Value::BIGINT(0)))),aggregate);
 check(RewriteCorrelatedScalarSubquery::split_subquery(having).having==having,"HAVING bound only immediately above Aggregate");
 bool source_error=false;
 try { RewriteCorrelatedScalarSubquery::split_subquery(filtered); }
 catch(const CorrelatedSubqueryOperatorError &error) {
  source_error=error.condition=="_LEGACY_ERROR_TEMP_2027" && error.parameters.at("pos")==" below filter" &&
   error.parameters.at("op")==filtered->child()->tree_string();
 }
 check(source_error,"split preserves source runtime category and offending child below Filter");
}
void lateral_pipeline(const DecorrelateInnerQueryServices&s){
 auto x=attr("x");auto input=relation({x});auto value=make<Alias>(outer_ref(x),"v");auto right=make<Project>(Names{value},make<OneRowRelation>());auto hint=std::make_shared<HintInfo>(HintInfo{BROADCAST});
 for(const auto&type:std::vector<JoinType::Ptr>{make<Inner>(),make<LeftOuter>(),make<Cross>()}){
  auto sub=make<LateralSubquery>(right,Expression::Children{x},ExprId::new_expr_id(),Expression::Children{},hint);
  auto source=make<LateralJoin>(input,sub,type,std::optional<Expr>{});auto original=source->output();auto pull=make<PullupCorrelatedPredicates>(s);
  auto pulled=pull->apply(source);auto trim=as<Project>(pulled);check(trim->output().size()==original.size()&&trim->output().at(1)->expr_id()==original.at(1)->expr_id(),"lateral expanded domain output trimmed to original identity");
  check(pull->apply(pulled)->fast_equals(*pulled),"lateral pull-up idempotency");
  auto lowered=as<Project>(make<RewriteLateralSubquery>(s.domain)->apply(pulled));auto join=as<Join>(lowered->child());
  check(*join->join_type()==*type&&join->hint().right_hint==std::optional<HintInfo>(*hint)&&!join->hint().left_hint,"original join type retained and subquery hint applied to right side");
  check(!join->exists([](const Plan&p){return bool(planning_cast<const DomainJoin>(p))||bool(planning_cast<const LateralJoin>(p));}),"actual pull-up/decorrelate/domain/lateral chain leaves ordinary Join/Aggregate");
  check(join->condition()&& !SubExprUtils::has_outer_references(*join),"lateral join conditions joined and no outer wrappers");
  check(make<RewriteLateralSubquery>(s.domain)->apply(lowered)==lowered,"lowered lateral rule identity");
 }
 auto condition=gt(value->to_attribute(),lit(0),s);auto sub=make<LateralSubquery>(right,Expression::Children{x});
 auto source=make<LateralJoin>(input,sub,make<Inner>(),condition);auto lowered=as<Project>(make<RewriteLateralSubquery>(s.domain)->apply(make<PullupCorrelatedPredicates>(s)->apply(source)));
 auto combined=as<And>(as<Join>(lowered->child())->condition().value());check(combined->left()==condition,"original Lateral condition precedes pulled conditions");
 rejects([&]{make<PullupCorrelatedPredicates>(s)->apply(nullptr);},"null pull-up plan rejected");rejects([&]{make<RewriteLateralSubquery>(s.domain)->apply(nullptr);},"null lateral plan rejected");
}
}

namespace {
template<class Scenario>
void with_fixture(Scenario scenario) {
    duckdb::DuckDB db(nullptr);
    auto lease=lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(db));
    auto owner=lease.get();
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([&](PlanningOwnerAccess &) {
        auto backend=make<lemo::NativeSetOperationBackend>(lease);DecorrelateInnerQueryServices s;
        using BackendCaptures=std::tuple<PlanningBorrow<const lemo::NativeSetOperationBackend>>;
        s.domain.bind_comparison=closure<CorrelationComparisonBinder>(BackendCaptures{backend},[](PlanningOwnerAccess &,const BackendCaptures &captures,PlanningBorrow<const BinaryComparison> e){return std::get<0>(captures)->comparison(e);});
        using EvalCaptures=std::tuple<QualifiedNative<lemo::NativePlanningConnection>>;
        auto evaluator=closure<ConstantEvaluator>(EvalCaptures{qualify_native(lease)},[](PlanningOwnerAccess &,const EvalCaptures &captures,const Expr &e){return lemo::CatalystExpressionCompiler(*std::get<0>(captures).get().get(),AttributeSeq({})).evaluate_for_folding(e);});
        using ZeroEvaluator=decltype(s.eval_aggregate_on_zero_tuples);
        s.eval_aggregate_on_zero_tuples=closure<ZeroEvaluator>(std::tuple{evaluator},[](PlanningOwnerAccess &,const std::tuple<ConstantEvaluator> &captures,const Aggregate &a){return RewriteCorrelatedScalarSubquery::eval_aggregate_on_zero_tuples(a,std::get<0>(captures));});
        scenario(owner, s);
    });
}
} // namespace

TEST(PullupSubqueries, ExpressionFamilies) {
    with_fixture([](const auto &owner, auto &s) { expression_families(*owner,s); });
}

TEST(PullupSubqueries, LegacyAndJoinOptions) {
    with_fixture([](const auto &, auto &s) { legacy_and_join_options(s); });
}

TEST(PullupSubqueries, AggregateFlags) {
    with_fixture([](const auto &owner, auto &s) { aggregate_flags(*owner,s); });
}

TEST(PullupSubqueries, LateralPipeline) {
    with_fixture([](const auto &, auto &s) { lateral_pipeline(s); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
