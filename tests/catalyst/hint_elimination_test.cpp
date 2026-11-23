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
#include "cspark/catalyst/optimizer/eliminate_resolved_hint.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/subquery_expression.hpp"
#include "cspark/catalyst/analysis/unresolved_attribute.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace d=duckdb;using Ptr=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;
void check(bool v,const char*m){if(!v)throw std::runtime_error(m);}
template<class F>void rejects(F f,const std::string&s){try{f();}catch(const std::exception&e){if(std::string(e.what()).find(s)!=std::string::npos)return;throw;}throw std::runtime_error("expected: "+s);}
class Source final:public c::LeafNode{
public:
    Source(Attrs attrs,std::optional<int64_t> bound=10,c::Statistics stats=c::Statistics(50,10),bool constrained=false):attrs_(std::move(attrs)),bound_(bound),stats_(std::move(stats)),constrained_(constrained){}
    Attrs output()const override{++reads;return attrs_;}Attrs metadata_output()const override{return attrs_;}
    std::optional<int64_t>max_rows()const override{++bound_reads;return bound_;}
    c::Statistics compute_stats(const c::StatisticsOptions&)const override{return stats_;}
    std::string node_name()const override{return "HintSourceFixture";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    mutable int reads=0,bound_reads=0;
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override{return copy_with_children({});}
    Ptr copy_with_children(Children)const override{return std::make_shared<Source>(attrs_,bound_,stats_,constrained_);}
    bool same_parameters(const c::LogicalPlan&p)const override{const auto&s=static_cast<const Source&>(p);if(bound_!=s.bound_||constrained_!=s.constrained_||!(stats_==s.stats_)||attrs_.size()!=s.attrs_.size())return false;for(size_t i=0;i<attrs_.size();++i)if(!attrs_[i]->fast_equals(*s.attrs_[i]))return false;return true;}
    size_t parameter_hash()const override{return attrs_.size();}
    c::ExpressionSet compute_valid_constraints(const c::ConstraintOptions&)const override{return constrained_?c::ExpressionSet({attrs_[0]}):c::ExpressionSet{};}
private:const Attrs attrs_;const std::optional<int64_t>bound_;const c::Statistics stats_;const bool constrained_;
};
class Handler final:public c::HintErrorHandler{
public:
    std::vector<c::HintInfo>overridden,unmatched;bool reject=false;
    void hint_not_recognized(const std::string&,const std::vector<Expr>&)override{throw std::logic_error("unexpected recognition callback");}
    void hint_relations_not_found(const std::string&,const std::vector<std::any>&,const std::set<std::vector<std::string>>&)override{throw std::logic_error("unexpected relation callback");}
    void join_not_found_for_join_hint(const c::HintInfo&h)override{unmatched.push_back(h);}
    void join_hint_not_supported(const c::HintInfo&,const std::string&)override{throw std::logic_error("unexpected strategy callback");}
    void hint_overridden(const c::HintInfo&h)override{overridden.push_back(h);if(reject)throw std::runtime_error("conflict rejected");}
};
class Query final:public c::SubqueryExpression<c::LogicalPlan>{
public:
    Query(PlanPtr p,Expressions outer={},std::shared_ptr<const c::HintInfo>hint={},c::ExprId id=c::ExprId::new_expr_id()):SubqueryExpression(std::move(p),std::move(outer),id,{},std::move(hint)){}
    bool nullable()const override{return true;}d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::shared_ptr<const c::PlanExpression<c::LogicalPlan>>with_new_plan(PlanPtr p)const override{return std::make_shared<Query>(std::move(p),outer_attrs(),hint(),expr_id());}
    std::shared_ptr<const SubqueryExpression>with_new_outer_attrs(Expressions outer)const override{return std::make_shared<Query>(plan(),std::move(outer),hint(),expr_id());}
    std::shared_ptr<const SubqueryExpression>with_new_hint(std::shared_ptr<const c::HintInfo>h)const override{return std::make_shared<Query>(plan(),outer_attrs(),std::move(h),expr_id());}
    std::string node_name()const override{return "HintQueryFixture";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&e)const override{const auto&q=static_cast<const Query&>(e);return expr_id()==q.expr_id()&&bool(hint())==bool(q.hint())&&(!hint()||*hint()==*q.hint())&&plan()->fast_equals(*q.plan());}
    size_t parameter_hash()const override{return plan()->hash_code()^expr_id().hash_code();}
    Expr copy_with_children(Children e)const override{return std::make_shared<Query>(plan(),std::move(e),hint(),expr_id());}
};
class Executor final:public c::RuleExecutor<c::LogicalPlan>{
public:explicit Executor(std::shared_ptr<const c::Rule<c::LogicalPlan>>r):rule_(std::move(r)){}
protected:std::string name()const override{return "HintEliminationFixture";}
    std::vector<Batch>batches()const override{return {{"EliminateResolvedHint",fixed_point(10),{rule_}}};}
private:const std::shared_ptr<const c::Rule<c::LogicalPlan>>rule_;
};
auto attribute(const char*n,bool nullable=true){return std::make_shared<c::AttributeReference>(n,d::LogicalType::BOOLEAN,nullable);}
Ptr hint(Ptr p,c::JoinStrategyHint strategy){return std::make_shared<c::ResolvedHint>(std::move(p),c::HintInfo{strategy});}
void hint_nodes_and_rule(){
    auto a=attribute("a"),b=attribute("b");auto l=std::make_shared<Source>(Attrs{a}),r=std::make_shared<Source>(Attrs{b});
    auto unresolved=std::make_shared<c::UnresolvedHint>("broadcast",c::LogicalPlan::Expressions{c::UnresolvedAttribute::quoted("relation")},l);
    check(unresolved->resolved()&&!unresolved->parameters()[0]->resolved()&&unresolved->same_output(*l)&&unresolved->has_own_pattern(c::TreePattern::UNRESOLVED_HINT),"unresolved hint parameters do not block child analysis");
    auto resolved=hint(l,c::BROADCAST);check(resolved->canonicalized()->fast_equals(*l->canonicalized())&&!resolved->max_rows(),"ResolvedHint canonicalizes away without inventing bound forwarding");
    check(resolved->clone()->fast_equals(*resolved)&&unresolved->clone()->fast_equals(*unresolved),"hint node copies preserve product fields");
    Handler handler;auto rule=std::make_shared<c::EliminateResolvedHint>(handler);
    auto nested=hint(std::make_shared<c::Filter>(a,hint(l,c::SHUFFLE_HASH)),c::SHUFFLE_MERGE);
    auto original=std::make_shared<c::Join>(nested,hint(r,c::BROADCAST),std::make_shared<c::Inner>());
    auto result=std::static_pointer_cast<const c::Join>(rule->apply(original));
    check(result->hint().left_hint&&result->hint().right_hint&&result->hint().left_hint->strategy==c::SHUFFLE_MERGE&&result->hint().right_hint->strategy==c::BROADCAST,"top-down nested priority is preserved independently per join side");
    check(handler.overridden.size()==1&&handler.overridden[0].strategy==c::SHUFFLE_HASH&&handler.unmatched.empty(),"conflicting inner hint reports exact overridden value");
    check(!result->exists([](const Ptr&p){return dynamic_cast<const c::ResolvedHint*>(p.get())!=nullptr;}),"all ordinary ResolvedHint nodes eliminated");
    check(original->hint().is_empty()&&rule->apply(result)->fast_equals(*result),"source plan fields remain unchanged and elimination is idempotent");
    Executor executor(rule);auto fixed=executor.execute(std::make_shared<c::Join>(l,hint(r,c::BROADCAST),std::make_shared<c::Inner>()));
    check(std::static_pointer_cast<const c::Join>(fixed)->hint().right_hint->strategy==c::BROADCAST,"upstream fixed-point RuleExecutor scenario uses the real rule");
    Handler existing_handler;c::EliminateResolvedHint existing_rule(existing_handler);
    auto existing=std::make_shared<c::Join>(hint(l,c::BROADCAST),r,std::make_shared<c::Inner>(),std::nullopt,c::JoinHint{c::HintInfo{},std::nullopt});
    auto kept=std::static_pointer_cast<const c::Join>(existing_rule.apply(existing));
    check(kept->hint()==existing->hint()&&existing_handler.unmatched.size()==1,"Some(empty HintInfo) is still an existing JoinHint and prevents extraction");
    Handler rejected;rejected.reject=true;c::EliminateResolvedHint rejecting(rejected);
    rejects([&]{rejecting.apply(original);},"conflict rejected");check(original->hint().is_empty(),"handler failure propagates without publishing rewritten input");
}
void set_operations(){
    auto a=attribute("a",true),b=attribute("b",false);auto l=std::make_shared<Source>(Attrs{a},8,c::Statistics(70,8)),r=std::make_shared<Source>(Attrs{b},3,c::Statistics(30,3),true);
    auto intersection=std::make_shared<c::Intersect>(l,r,false);auto difference=std::make_shared<c::Except>(l,r,false);
    check(intersection->resolved()&&intersection->output()[0]->expr_id()==a->expr_id()&&!intersection->output()[0]->nullable()&&difference->output()[0]==a,"set output identity and intersection AND nullability differ from Except");
    check(intersection->metadata_output().empty()&&difference->metadata_output().empty()&&intersection->max_rows()==3&&difference->max_rows()==8,"set metadata visibility and distinct row bounds");
    check(intersection->constraints({}).contains(a)&&!intersection->constraints({}).contains(b)&&!difference->constraints({}).contains(a),"only Intersect rewrites right constraints into left output identity");
    auto key=c::DistinctKeys{c::ExpressionSet({a})};check(intersection->distinct_keys({})==key&&difference->distinct_keys({})==key,"distinct set operations establish full-output key");
    check(std::make_shared<c::Intersect>(l,r,true)->distinct_keys({}).empty()&&std::make_shared<c::Except>(l,r,true)->distinct_keys({}).empty(),"ALL branch retains source unknown-key default");
    check(!std::make_shared<c::Except>(l,l,false)->resolved(),"duplicate identities prevent set operation resolution");
    auto mismatch=std::make_shared<Source>(Attrs{std::make_shared<c::AttributeReference>("different_type",d::LogicalType::INTEGER)});
    check(!std::make_shared<c::Intersect>(l,mismatch,false)->resolved(),"mismatched native types require analysis coercion, not forced distribution");
    auto lazy=std::make_shared<c::Intersect>(l,r,true);l->reads=r->reads=0;lazy->output();lazy->output();check(l->reads==1&&r->reads==1,"default output caching evaluates each child once");
    auto eager=std::make_shared<c::Except>(l,r,true,c::SetOperationOptions{false});l->reads=0;eager->output();eager->output();check(l->reads==2,"output cache option false preserves uncached source branch");
    check(intersection->stats({})==c::Statistics(30)&&std::make_shared<c::Intersect>(l,r,false)->stats({true})==c::Statistics(30,3),"Intersect size-only/CBO choose smaller bytes with correct row-count policy");
    check(difference->stats({})==l->stats({}),"Except fallback preserves complete left statistics");
    c::ColumnStat column;column.distinct_count=c::BigInt(4);
    c::Statistics rich(30,8,c::AttributeMap<c::ColumnStat>({{a,column}}),true);auto rich_left=std::make_shared<Source>(Attrs{a},8,rich);
    check(std::make_shared<c::Except>(rich_left,r,false)->stats({true})==rich,"Except preserves nonempty column and runtime facts through BasicStats fallback");
    check(std::make_shared<c::Intersect>(rich_left,r,false)->stats({true})==c::Statistics(30,3),"Intersect CBO byte tie chooses right row count and drops columns/runtime");
    auto unknown=std::make_shared<Source>(Attrs{a},std::nullopt);r->bound_reads=0;
    check(!std::make_shared<c::Intersect>(unknown,r,true)->max_rows()&&r->bound_reads==0,"unknown left bound short-circuits right bound inspection");
    Handler handler;c::EliminateResolvedHint rule(handler);
    auto set=std::make_shared<c::Except>(hint(l,c::BROADCAST),hint(r,c::SHUFFLE_HASH),false);
    auto join=std::make_shared<c::Join>(set,std::make_shared<Source>(Attrs{attribute("other")}),std::make_shared<c::Inner>());
    auto result=std::static_pointer_cast<const c::Join>(rule.apply(join));
    check(result->hint().left_hint&&result->hint().left_hint->strategy==c::BROADCAST&&handler.unmatched.size()==1&&handler.unmatched[0].strategy==c::SHUFFLE_HASH,"set operation extraction uses only left side, right leftover is warned and removed");
    auto intersect_join=std::make_shared<c::Join>(std::make_shared<c::Intersect>(hint(l,c::BROADCAST),r,false),std::make_shared<Source>(Attrs{attribute("third")}),std::make_shared<c::Inner>());
    auto intersect_result=std::static_pointer_cast<const c::Join>(rule.apply(intersect_join));
    check(intersect_result->hint().left_hint&&intersect_result->hint().left_hint->strategy==c::BROADCAST,"Intersect left branch also participates in original hint extraction");
}
void subquery_policy(){
    auto source=std::make_shared<Source>(Attrs{attribute("a")});auto query=std::make_shared<Query>(hint(source,c::BROADCAST));
    auto plan=std::make_shared<c::Filter>(query,source);Handler handler;c::EliminateResolvedHint enabled(handler);
    auto result=enabled.apply(plan);auto pulled=std::dynamic_pointer_cast<const Query>(result->expressions()[0]);
    check(pulled&&pulled->hint()&&pulled->hint()->strategy==c::BROADCAST&&pulled->plan()==source&&handler.unmatched.empty(),"default query option pulls root hint into actual SubqueryExpression");
    c::EliminateResolvedHint disabled(handler,false);auto not_pulled=disabled.apply(plan);
    check(!std::static_pointer_cast<const Query>(not_pulled->expressions()[0])->hint()&&dynamic_cast<const c::ResolvedHint*>(query->plan().get()),"disabled option leaves inner plan untouched rather than cleaning across scope");
    auto prehinted=std::make_shared<Query>(query->plan(),c::Expression::Children{},std::make_shared<const c::HintInfo>(c::HintInfo{c::SHUFFLE_MERGE}));
    auto existing=enabled.apply(std::make_shared<c::Filter>(prehinted,source));auto q=std::static_pointer_cast<const Query>(existing->expressions()[0]);
    check(q->hint()->strategy==c::SHUFFLE_MERGE&&dynamic_cast<const c::ResolvedHint*>(q->plan().get()),"existing subquery hint is preserved without unrequested recursive elimination");
}
}
int main(){try{hint_nodes_and_rule();set_operations();subquery_policy();std::cout<<"Hint elimination and set-operation contracts passed\n";return 0;}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
