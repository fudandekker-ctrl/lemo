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
#include "lemo/catalyst/optimizer/eliminate_resolved_hint.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/subquery_expression.hpp"
#include "lemo/catalyst/analysis/unresolved_attribute.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace d=duckdb;using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string&s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected: "+s);}
template<class T,class... Args>auto make(Args &&...args){auto access=c::CurrentAccess::get();return c::NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class T,class U>auto cast(const c::PlanningBorrow<U> &value){auto access=c::CurrentAccess::get();return access.template cast<T>(value);}
class Source final:public c::LeafNode{
    using Local=std::tuple<Attrs,std::optional<int64_t>,c::Statistics,bool>;using Stored=typename c::FieldCodec<Local>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<Stored,int,int>fields;};friend struct c::NodeFactory<Source>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,Attrs attrs,std::optional<int64_t>bound=10,c::Statistics stats=c::Statistics(50,10),bool constrained=false){
        return {capture_origin(),prepare_children(access,{}),{c::FieldCodec<Local>::store(access,Local(std::move(attrs),bound,std::move(stats),constrained)),0,0}};
    }
    Local values()const{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    Attrs attrs()const{return std::get<0>(values());}
public:
    Source(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::LeafNode::Trace(v);fields_.Trace(v);}
    Attrs output()const override{++reads();return attrs();}Attrs metadata_output()const override{return attrs();}
    std::optional<int64_t>max_rows()const override{++bound_reads();return std::get<1>(values());}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{return std::get<2>(values());}
    std::string node_name()const override{return "HintSourceFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    int &reads()const{return fields_.get<1>();}int &bound_reads()const{return fields_.get<2>();}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{const auto data=values();return make<Source>(std::get<0>(data),std::get<1>(data),std::get<2>(data),std::get<3>(data));}
    bool same_parameters(const c::LogicalPlan&p)const override{
        const auto left=values(),right=static_cast<const Source&>(p).values();const auto &a=std::get<0>(left),&b=std::get<0>(right);
        if(std::get<1>(left)!=std::get<1>(right)||std::get<3>(left)!=std::get<3>(right)||!(std::get<2>(left)==std::get<2>(right))||a.size()!=b.size())return false;
        for(size_t i=0;i<a.size();++i)if(!a[i]->fast_equals(*b[i]))return false;return true;
    }
    size_t parameter_hash()const override{return attrs().size();}
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions&)const override{const auto data=values();return std::get<3>(data)?c::ExpressionSet({std::get<0>(data)[0]}):c::ExpressionSet{};}
private:mutable c::PlanningFields<Stored,int,int>fields_;
};
class Handler final:public c::HintErrorHandler{
    using Hints=std::vector<c::QualifiedNative<c::HintInfo>>;
    struct GCArgs{std::tuple<Hints,Hints,bool>fields;};friend struct c::NodeFactory<Handler>;
    static GCArgs prepare(c::PlanningOwnerAccess &){return {{Hints{},Hints{},false}};}
    static std::vector<c::HintInfo>read(const Hints &values){std::vector<c::HintInfo>out;for(const auto &value:values)out.push_back(value.get());return out;}
public:
    Handler(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::HintErrorHandler(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::HintErrorHandler::Trace(v);fields_.Trace(v);}
    std::vector<c::HintInfo>overridden()const{return read(fields_.get<0>());}std::vector<c::HintInfo>unmatched()const{return read(fields_.get<1>());}
    bool &reject()const{return fields_.get<2>();}
    void hint_not_recognized(const std::string&,const std::vector<Expr>&)const override{throw std::logic_error("unexpected recognition callback");}
    void hint_relations_not_found(const std::string&,const std::vector<std::any>&,const std::set<std::vector<std::string>>&)const override{throw std::logic_error("unexpected relation callback");}
    void join_not_found_for_join_hint(const c::HintInfo&h)const override{fields_.get<1>().push_back(c::qualify_native(h));}
    void join_hint_not_supported(const c::HintInfo&,const std::string&)const override{throw std::logic_error("unexpected strategy callback");}
    void hint_overridden(const c::HintInfo&h)const override{fields_.get<0>().push_back(c::qualify_native(h));if(reject())throw std::runtime_error("conflict rejected");}
private:mutable c::PlanningFields<Hints,Hints,bool>fields_;
};
class Query final:public c::SubqueryExpression<c::LogicalPlan>{
    using Base=c::SubqueryExpression<c::LogicalPlan>;
    struct GCArgs{PreparedBase base;};friend struct c::NodeFactory<Query>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,PlanPtr p,Expressions outer={},std::shared_ptr<const c::HintInfo>hint={},c::ExprId id=c::ExprId::new_expr_id()){
        return {prepare_base(access,std::move(p),std::move(outer),id,{},std::move(hint))};
    }
public:
    Query(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:Base(access,std::move(args.base)){}
    bool nullable()const override{return true;}d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    c::PlanningBorrow<const c::PlanExpression<c::LogicalPlan>>with_new_plan(PlanPtr p)const override{return make<Query>(std::move(p),outer_attrs(),hint(),expr_id());}
    c::PlanningBorrow<const Base>with_new_outer_attrs(Expressions outer)const override{return make<Query>(plan(),std::move(outer),hint(),expr_id());}
    c::PlanningBorrow<const Base>with_new_hint(std::shared_ptr<const c::HintInfo>h)const override{return make<Query>(plan(),outer_attrs(),std::move(h),expr_id());}
    std::string node_name()const override{return "HintQueryFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&e)const override{const auto&q=static_cast<const Query&>(e);return expr_id()==q.expr_id()&&bool(hint())==bool(q.hint())&&(!hint()||*hint()==*q.hint())&&plan()->fast_equals(*q.plan());}
    size_t parameter_hash()const override{return plan()->hash_code()^expr_id().hash_code();}
    Expr copy_with_children(Children e)const override{return make<Query>(plan(),std::move(e),hint(),expr_id());}
};
class Executor final:public c::RuleExecutor<c::LogicalPlan>{
    struct GCArgs{std::tuple<cppgc::Member<const c::Rule<c::LogicalPlan>>>fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(c::PlanningOwnerAccess &access,c::PlanningBorrow<const c::Rule<c::LogicalPlan>>r){return {{access.member(r)}};}
public:
    Executor(c::PlanningOwnerAccess &access,GCArgs &&args)noexcept:c::RuleExecutor<c::LogicalPlan>(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{c::RuleExecutor<c::LogicalPlan>::Trace(v);fields_.Trace(v);}
protected:std::string name()const override{return "HintEliminationFixture";}
    std::vector<Batch>batches()const override{auto access=c::CurrentAccess::get();return {{"EliminateResolvedHint",fixed_point(10),{access.local(fields_.get<0>())}}};}
private:c::PlanningFields<cppgc::Member<const c::Rule<c::LogicalPlan>>>fields_;
};
auto attribute(const char*n,bool nullable=true){return make<c::AttributeReference>(n,d::LogicalType::BOOLEAN,nullable);}
Ptr hint(Ptr p,c::JoinStrategyHint strategy){return make<c::ResolvedHint>(std::move(p),c::HintInfo{strategy});}
void hint_nodes_and_rule(){
    auto a=attribute("a"),b=attribute("b");auto l=make<Source>(Attrs{a}),r=make<Source>(Attrs{b});
    auto unresolved=make<c::UnresolvedHint>("broadcast",c::LogicalPlan::Expressions{c::UnresolvedAttribute::quoted("relation")},l);
    check(unresolved->resolved()&&!unresolved->parameters()[0]->resolved()&&unresolved->same_output(*l)&&unresolved->has_own_pattern(c::TreePattern::UNRESOLVED_HINT),"unresolved hint parameters do not block child analysis");
    auto resolved=hint(l,c::BROADCAST);check(resolved->canonicalized()->fast_equals(*l->canonicalized())&&!resolved->max_rows(),"ResolvedHint canonicalizes away without inventing bound forwarding");
    check(resolved->clone()->fast_equals(*resolved)&&unresolved->clone()->fast_equals(*unresolved),"hint node copies preserve product fields");
    auto handler=make<Handler>();auto rule=make<c::EliminateResolvedHint>(handler);
    auto nested=hint(make<c::Filter>(a,hint(l,c::SHUFFLE_HASH)),c::SHUFFLE_MERGE);
    auto original=make<c::Join>(nested,hint(r,c::BROADCAST),make<c::Inner>());
    auto result=cast<const c::Join>(rule->apply(original));
    check(result->hint().left_hint&&result->hint().right_hint&&result->hint().left_hint->strategy==c::SHUFFLE_MERGE&&result->hint().right_hint->strategy==c::BROADCAST,"top-down nested priority is preserved independently per join side");
    const auto overridden=handler->overridden();
    check(overridden.size()==1&&overridden[0].strategy==c::SHUFFLE_HASH&&handler->unmatched().empty(),"conflicting inner hint reports exact overridden value");
    check(!result->exists([](const Ptr&p){return dynamic_cast<const c::ResolvedHint*>(&*p)!=nullptr;}),"all ordinary ResolvedHint nodes eliminated");
    check(original->hint().is_empty()&&rule->apply(result)->fast_equals(*result),"source plan fields remain unchanged and elimination is idempotent");
    auto executor=make<Executor>(rule);auto fixed=executor->execute(make<c::Join>(l,hint(r,c::BROADCAST),make<c::Inner>()));
    check(cast<const c::Join>(fixed)->hint().right_hint->strategy==c::BROADCAST,"upstream fixed-point RuleExecutor scenario uses the real rule");
    auto existing_handler=make<Handler>();auto existing_rule=make<c::EliminateResolvedHint>(existing_handler);
    auto existing=make<c::Join>(hint(l,c::BROADCAST),r,make<c::Inner>(),std::nullopt,c::JoinHint{c::HintInfo{},std::nullopt});
    auto kept=cast<const c::Join>(existing_rule->apply(existing));
    check(kept->hint()==existing->hint()&&existing_handler->unmatched().size()==1,"Some(empty HintInfo) is still an existing JoinHint and prevents extraction");
    auto rejected=make<Handler>();rejected->reject()=true;auto rejecting=make<c::EliminateResolvedHint>(rejected);
    rejects([&]{rejecting->apply(original);},"conflict rejected");check(original->hint().is_empty(),"handler failure propagates without publishing rewritten input");
}
void set_operations(){
    auto a=attribute("a",true),b=attribute("b",false);auto l=make<Source>(Attrs{a},8,c::Statistics(70,8)),r=make<Source>(Attrs{b},3,c::Statistics(30,3),true);
    auto intersection=make<c::Intersect>(l,r,false);auto difference=make<c::Except>(l,r,false);
    check(intersection->resolved()&&intersection->output()[0]->expr_id()==a->expr_id()&&!intersection->output()[0]->nullable()&&difference->output()[0]==a,"set output identity and intersection AND nullability differ from Except");
    check(intersection->metadata_output().empty()&&difference->metadata_output().empty()&&intersection->max_rows()==3&&difference->max_rows()==8,"set metadata visibility and distinct row bounds");
    check(intersection->constraints({}).contains(a)&&!intersection->constraints({}).contains(b)&&!difference->constraints({}).contains(a),"only Intersect rewrites right constraints into left output identity");
    auto key=c::DistinctKeys{c::ExpressionSet({a})};check(intersection->distinct_keys({})==key&&difference->distinct_keys({})==key,"distinct set operations establish full-output key");
    check(make<c::Intersect>(l,r,true)->distinct_keys({}).empty()&&make<c::Except>(l,r,true)->distinct_keys({}).empty(),"ALL branch retains source unknown-key default");
    check(!make<c::Except>(l,l,false)->resolved(),"duplicate identities prevent set operation resolution");
    auto mismatch=make<Source>(Attrs{make<c::AttributeReference>("different_type",d::LogicalType::INTEGER)});
    check(!make<c::Intersect>(l,mismatch,false)->resolved(),"mismatched native types require analysis coercion, not forced distribution");
    auto lazy=make<c::Intersect>(l,r,true);l->reads()=r->reads()=0;lazy->output();lazy->output();check(l->reads()==1&&r->reads()==1,"default output caching evaluates each child once");
    auto eager=make<c::Except>(l,r,true,c::SetOperationOptions{false});l->reads()=0;eager->output();eager->output();check(l->reads()==2,"output cache option false preserves uncached source branch");
    check(intersection->stats({})==c::Statistics(30)&&make<c::Intersect>(l,r,false)->stats({true})==c::Statistics(30,3),"Intersect size-only/CBO choose smaller bytes with correct row-count policy");
    check(difference->stats({})==l->stats({}),"Except fallback preserves complete left statistics");
    c::ColumnStat column;column.distinct_count=c::BigInt(4);
    c::Statistics rich(30,8,c::AttributeMap<c::ColumnStat>({{a,column}}),true);auto rich_left=make<Source>(Attrs{a},8,rich);
    check(make<c::Except>(rich_left,r,false)->stats({true})==rich,"Except preserves nonempty column and runtime facts through BasicStats fallback");
    check(make<c::Intersect>(rich_left,r,false)->stats({true})==c::Statistics(30,3),"Intersect CBO byte tie chooses right row count and drops columns/runtime");
    auto unknown=make<Source>(Attrs{a},std::nullopt);r->bound_reads()=0;
    check(!make<c::Intersect>(unknown,r,true)->max_rows()&&r->bound_reads()==0,"unknown left bound short-circuits right bound inspection");
    auto handler=make<Handler>();auto rule=make<c::EliminateResolvedHint>(handler);
    auto set=make<c::Except>(hint(l,c::BROADCAST),hint(r,c::SHUFFLE_HASH),false);
    auto join=make<c::Join>(set,make<Source>(Attrs{attribute("other")}),make<c::Inner>());
    auto result=cast<const c::Join>(rule->apply(join));
    const auto unmatched=handler->unmatched();
    check(result->hint().left_hint&&result->hint().left_hint->strategy==c::BROADCAST&&unmatched.size()==1&&unmatched[0].strategy==c::SHUFFLE_HASH,"set operation extraction uses only left side, right leftover is warned and removed");
    auto intersect_join=make<c::Join>(make<c::Intersect>(hint(l,c::BROADCAST),r,false),make<Source>(Attrs{attribute("third")}),make<c::Inner>());
    auto intersect_result=cast<const c::Join>(rule->apply(intersect_join));
    check(intersect_result->hint().left_hint&&intersect_result->hint().left_hint->strategy==c::BROADCAST,"Intersect left branch also participates in original hint extraction");
}
void subquery_policy(){
    auto source=make<Source>(Attrs{attribute("a")});auto query=make<Query>(hint(source,c::BROADCAST));
    auto plan=make<c::Filter>(query,source);auto handler=make<Handler>();auto enabled=make<c::EliminateResolvedHint>(handler);
    auto result=enabled->apply(plan);auto pulled=cast<const Query>(result->expressions()[0]);
    check(pulled&&pulled->hint()&&pulled->hint()->strategy==c::BROADCAST&&pulled->plan()==source&&handler->unmatched().empty(),"default query option pulls root hint into actual SubqueryExpression");
    auto disabled=make<c::EliminateResolvedHint>(handler,false);auto not_pulled=disabled->apply(plan);
    check(!cast<const Query>(not_pulled->expressions()[0])->hint()&&dynamic_cast<const c::ResolvedHint*>(&*query->plan()),"disabled option leaves inner plan untouched rather than cleaning across scope");
    auto prehinted=make<Query>(query->plan(),c::Expression::Children{},std::make_shared<const c::HintInfo>(c::HintInfo{c::SHUFFLE_MERGE}));
    auto existing=enabled->apply(make<c::Filter>(prehinted,source));auto q=cast<const Query>(existing->expressions()[0]);
    check(q->hint()->strategy==c::SHUFFLE_MERGE&&dynamic_cast<const c::ResolvedHint*>(&*q->plan()),"existing subquery hint is preserved without unrequested recursive elimination");
}
void retained_handler(lemo::execution::PlanningHeapHost &host){
    auto root=host.export_root([](c::PlanningOwnerAccess &){
        auto handler=make<Handler>();handler->reject()=true;return make<c::EliminateResolvedHint>(handler);
    });
    host.collect();
    host.invoke([&](c::PlanningOwnerAccess &access){
        auto a=attribute("retained");auto source=make<Source>(Attrs{a});
        auto left=hint(hint(source,c::SHUFFLE_HASH),c::SHUFFLE_MERGE);
        auto plan=make<c::Join>(left,make<Source>(Attrs{attribute("right")}),make<c::Inner>());
        rejects([&]{access.borrow(root)->apply(plan);},"conflict rejected");
    });
    root.reset();host.collect();
}

}

TEST(CatalystHintElimination, HintNodesAndRule) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { hint_nodes_and_rule(); });
}

TEST(CatalystHintElimination, SetOperations) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { set_operations(); });
}

TEST(CatalystHintElimination, SubqueryPolicy) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](c::PlanningOwnerAccess &) { subquery_policy(); });
}

TEST(CatalystHintElimination, RetainedHandler) {
    lemo::execution::PlanningHeapHost host;
    retained_handler(host);
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
