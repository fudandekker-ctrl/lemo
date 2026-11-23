#include "cspark/execution/joins/sort_merge_join_exec.hpp"
#include "cspark/execution/joins/cartesian_product_exec.hpp"
#include "cspark/execution/joins/broadcast_hash_join_exec.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include "cspark/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "cspark/execution/exchange/broadcast_exchange_exec.hpp"
#include "cspark/execution/joins/shuffled_hash_join_exec.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/execution/sort_exec.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include "cspark/catalyst/expressions/expression_set.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/nondeterministic.hpp"
#include <iostream>
namespace {
namespace c=cspark::catalyst; namespace e=cspark::execution; namespace j=e::joins; namespace x=e::exchange;
using Exprs=e::SparkPlan::Expressions; using Attrs=e::SparkPlan::Attributes;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F f){try{f();}catch(const std::exception &){return;}throw std::runtime_error("expected rejection");}
auto attr(const char *name){return std::make_shared<c::AttributeReference>(name,duckdb::LogicalType::INTEGER,false);}
c::SortOrder::Ordering asc(Exprs keys){c::SortOrder::Ordering result;for(auto &key:keys)result.push_back(std::make_shared<c::SortOrder>(key,c::SortDirection::ascending()));return result;}
class Input final : public e::LeafExecNode {
public:
    Input(Attrs attrs, c::PartitioningPtr partitioning, c::SortOrder::Ordering ordering = {}) : attrs_(std::move(attrs)), partitioning_(std::move(partitioning)), ordering_(std::move(ordering)) {}
    Attrs output() const override { return attrs_; }
    c::PartitioningPtr output_partitioning() const override { return partitioning_; }
    c::SortOrder::Ordering output_ordering() const override { return ordering_; }
    std::string node_name() const override { return "Input"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {attrs_.begin(), attrs_.end()}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "input leaf"); return std::make_shared<Input>(attrs_, partitioning_, ordering_); }
    Ptr copy_with_expressions(Expressions es) const override { c::ExpressionFieldRewriter r(es); auto attrs = r.rewrite(attrs_); r.require_consumed(); return std::make_shared<Input>(attrs, partitioning_, ordering_); }
    bool same_parameters(const e::SparkPlan &p) const override { const auto &other = static_cast<const Input &>(p); if (!(*partitioning_ == *other.partitioning_) || attrs_.size() != other.attrs_.size() || ordering_.size() != other.ordering_.size()) return false; for(size_t i=0;i<ordering_.size();++i) if(!ordering_[i]->fast_equals(*other.ordering_[i])) return false; for (size_t i = 0; i < attrs_.size(); ++i) if (!attrs_[i]->fast_equals(*other.attrs_[i])) return false; return true; }
    size_t parameter_hash() const override { return static_cast<size_t>(partitioning_->num_partitions()); }
    BatchRDDPtr do_execute() const override { throw std::logic_error("no data backend in property fixture"); }
private:
    Attrs attrs_;
    c::PartitioningPtr partitioning_;
    c::SortOrder::Ordering ordering_;
};

auto leaf(Attrs output,c::PartitioningPtr partitioning,c::SortOrder::Ordering ordering={}){return std::make_shared<Input>(output,partitioning,ordering);}
auto hash(Exprs keys,int count=7){return std::make_shared<c::HashPartitioning>(keys,count);}
void properties(){
    auto a=attr("a"),b=attr("b"),la=attr("la"),rb=attr("rb");
    auto lorder=std::make_shared<c::SortOrder>(la,c::SortDirection::ascending(),Exprs{a});
    auto rorder=std::make_shared<c::SortOrder>(rb,c::SortDirection::ascending(),Exprs{b});
    auto left=leaf({a,la},hash({a}),{lorder}),right=leaf({b,rb},hash({b}),{rorder});
    auto inner=std::make_shared<c::Inner>();
    auto smj=std::make_shared<j::SortMergeJoinExec>(Exprs{a},Exprs{b},inner,std::nullopt,left,right);
    check(smj->node_name()=="SortMergeJoin","source TreeNode strips Exec suffix");
    auto ordering=smj->output_ordering();
    check(ordering.size()==1 && ordering[0]->child()==a && ordering[0]->direction()==c::SortDirection::ascending() &&
        ordering[0]->null_ordering()==c::NullOrdering::nulls_first(),"SMJ primary key ASC NULL FIRST");
    auto equivalent=c::ExpressionSet(ordering[0]->same_order_expressions());
    check(equivalent.contains(la) && equivalent.contains(rb) && equivalent.contains(b),"inner SMJ preserves full equivalent ordering from both sides");
    check(c::SortOrder::ordering_satisfies(ordering,asc({b})) && x::ValidateRequirements::validate(*smj),"SMJ output satisfies right keys and child requirements");
    auto unsorted=std::make_shared<j::SortMergeJoinExec>(Exprs{a},Exprs{b},inner,std::nullopt,leaf({a},hash({a})),leaf({b},hash({b})));
    auto fallback=unsorted->output_ordering()[0];
    check(fallback->child()==a && c::ExpressionSet(fallback->same_order_expressions()).contains(b),"SMJ required ordering fallback still carries right equivalence");
    auto full=std::make_shared<j::SortMergeJoinExec>(Exprs{a},Exprs{b},std::make_shared<c::FullOuter>(),std::nullopt,left,right);
    check(full->output_ordering().empty() && full->output()[0]->nullable() && full->output()[2]->nullable() &&
        dynamic_cast<const c::UnknownPartitioning *>(full->output_partitioning().get()),"full SMJ drops ordering and nullable-extends both sides");
    auto left_outer=std::make_shared<j::SortMergeJoinExec>(Exprs{a},Exprs{b},std::make_shared<c::LeftOuter>(),std::nullopt,left,right);
    check(left_outer->output_ordering()[0]->child()==a && !c::ExpressionSet(left_outer->output_ordering()[0]->same_order_expressions()).contains(b),"outer SMJ cannot retain null-extended side ordering");
    auto single=std::make_shared<j::SortMergeJoinExec>(Exprs{a},Exprs{b},std::make_shared<c::LeftSingle>(),std::nullopt,left,right);
    rejects([&]{single->output_ordering();});
    auto hash_outer=std::make_shared<j::ShuffledHashJoinExec>(Exprs{a},Exprs{b},std::make_shared<c::LeftOuter>(),c::BuildLeft,std::nullopt,left,right);
    check(hash_outer->output_ordering().empty() && hash_outer->output_partitioning()==left->output_partitioning() && !hash_outer->output()[0]->nullable() &&
        hash_outer->output()[2]->nullable(),"SHJ uses ShuffledJoin output/partitioning and drops outer build ordering");
    auto hash_inner=std::make_shared<j::ShuffledHashJoinExec>(Exprs{a},Exprs{b},inner,c::BuildRight,std::nullopt,left,right);
    check(hash_inner->output_ordering()==left->output_ordering() && dynamic_cast<const c::PartitioningCollection *>(hash_inner->output_partitioning().get()),"SHJ streamed order plus both-side inner partitioning");
    auto hash_full=std::make_shared<j::ShuffledHashJoinExec>(Exprs{a},Exprs{b},std::make_shared<c::FullOuter>(),c::BuildRight,std::nullopt,left,right);
    check(hash_full->output_ordering().empty() && hash_full->output()[0]->nullable() && hash_full->output()[2]->nullable(),"full SHJ does not enter HashJoin output rejection path");
    auto condition=std::make_shared<c::Literal>(duckdb::Value::BOOLEAN(true));
    auto skew=std::make_shared<j::ShuffledHashJoinExec>(Exprs{a},Exprs{b},inner,c::BuildLeft,condition,left,right,true,true);
    auto copied=std::dynamic_pointer_cast<const j::ShuffledHashJoinExec>(skew->clone());
    check(copied && copied->fast_equals(*skew) && copied->hash_code()==skew->hash_code() && copied->build_side()==c::BuildLeft &&
        copied->is_skew_join() && copied->require_all_cluster_keys_for_distribution() && copied->condition()==skew->condition(),"SHJ constructor fields survive clone");
    check(dynamic_cast<const c::UnspecifiedDistribution *>(copied->required_child_distribution()[0].get()) && copied->node_name()=="ShuffledHashJoin(skew=true)","skew source distribution and node name");
    auto rewritten=std::dynamic_pointer_cast<const j::ShuffledHashJoinExec>(skew->transform_expressions_down([&](const c::Expression::Ptr &v)->std::optional<c::Expression::Ptr>{if(v==a)return la;return {};}));
    check(rewritten && rewritten->left_keys()[0]==la && rewritten->condition()==skew->condition() && rewritten->build_side()==c::BuildLeft,"SHJ expression rewrite retains boundaries and non-expression fields");
    auto smj_copy=std::dynamic_pointer_cast<const j::SortMergeJoinExec>(smj->clone());
    check(smj_copy && smj_copy->same_result(*smj) && smj_copy->hash_code()==smj->hash_code(),"SMJ canonical and copy identity");
    auto exists=attr("ex\"ists");
    auto existence=std::make_shared<j::ShuffledHashJoinExec>(Exprs{a},Exprs{b},std::make_shared<c::ExistenceJoin>(exists),c::BuildRight,std::nullopt,left,right);
    check(existence->to_json().find("ex\\\"ists")!=std::string::npos,"diagnostic JoinType safely quotes existence attribute names");
    check(copied->as_code().find("BuildLeft")!=std::string::npos && copied->as_code().find(left->as_code())!=std::string::npos,
        "asCode includes constructor build side and child fields");
    rejects([&]{smj->execute();});rejects([&]{hash_inner->execute();});
}
class RandomFixture final:public c::NondeterministicExpression<c::LeafExpression>{
public:
    bool nullable()const override{return false;} duckdb::LogicalType data_type()const override{return duckdb::LogicalType::INTEGER;}
    std::string node_name()const override{return "MetadataRandom";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&)const override{return true;}size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children)const override{return std::make_shared<RandomFixture>();}
};
void broadcast_hash_properties(){
    auto a=attr("a"),b=attr("b"),c_key=attr("c");
    auto left=leaf({a},hash({a,a})),right=leaf({b,c_key},std::make_shared<c::UnknownPartitioning>(0));
    auto inner=std::make_shared<c::Inner>();
    auto plan=std::make_shared<j::BroadcastHashJoinExec>(Exprs{a,a},Exprs{b,c_key},inner,c::BuildRight,std::nullopt,left,right);
    auto mode=std::dynamic_pointer_cast<const j::HashedRelationBroadcastMode>(std::dynamic_pointer_cast<const c::BroadcastDistribution>(plan->required_child_distribution()[1])->mode());
    check(mode && mode->keys().size()==2 && !mode->is_null_aware() && std::dynamic_pointer_cast<const c::BoundReference>(mode->keys()[0])->ordinal()==0 &&
        std::dynamic_pointer_cast<const c::BoundReference>(mode->keys()[1])->ordinal()==1,"BHJ broadcast mode uses native typed build slots");
    check(*mode==*mode->canonicalized() && !(*mode==*std::make_shared<j::HashedRelationBroadcastMode>(mode->keys(),true)),"hashed mode canonicalization and null-aware identity");
    auto expanded=std::dynamic_pointer_cast<const c::PartitioningCollection>(plan->output_partitioning());
    check(expanded && expanded->partitionings().size()==8 && expanded->num_partitions()==7 && *expanded->partitionings()[0]==*left->output_partitioning(),"source lazy one-to-many expansion keeps original first and limit eight");
    auto a2=attr("a2");auto two_key_left=leaf({a,a2},hash({a,a2}));
    const std::vector<Exprs> expected_keys{{a,a2},{b,a2},{a,c_key},{b,c_key}};
    for(int limit=1;limit<=4;++limit){
        auto bounded=std::make_shared<j::BroadcastHashJoinExec>(Exprs{a,a2},Exprs{b,c_key},inner,c::BuildRight,std::nullopt,two_key_left,right,false,j::BroadcastHashJoinOptions{limit});
        auto result=std::dynamic_pointer_cast<const c::PartitioningCollection>(bounded->output_partitioning());
        check(result && result->partitionings().size()==static_cast<size_t>(limit),"upstream expansion limit prefix size");
        for(int i=0;i<limit;++i)check(*result->partitionings()[i]==*hash(expected_keys[i]),"BroadcastJoinSuite expansion prefix order");
    }
    auto nested_partitioning=std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a,a2}),
        std::make_shared<c::RangePartitioning>(asc({a}),7),std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a2})}),std::make_shared<c::UnknownPartitioning>(7)});
    auto nested_left=leaf({a,a2},nested_partitioning);
    auto nested_join=std::make_shared<j::BroadcastHashJoinExec>(Exprs{a,a2},Exprs{b,c_key},inner,c::BuildRight,std::nullopt,nested_left,right);
    auto nested_result=std::dynamic_pointer_cast<const c::PartitioningCollection>(nested_join->output_partitioning());
    check(nested_result && nested_result->partitionings().size()==7 && nested_result->partitionings()[4]==nested_partitioning->partitionings()[1] &&
        std::dynamic_pointer_cast<const c::PartitioningCollection>(nested_result->partitionings()[5])->partitionings().size()==2,
        "nested collection structure and non-hash members preserved with per-hash expansion limits");
    auto disabled=std::make_shared<j::BroadcastHashJoinExec>(Exprs{a,a},Exprs{b,c_key},inner,c::BuildRight,std::nullopt,left,right,false,j::BroadcastHashJoinOptions{0});
    check(disabled->output_partitioning()==left->output_partitioning(),"expansion off preserves correct streamed guarantee");
    auto copy=std::dynamic_pointer_cast<const j::BroadcastHashJoinExec>(plan->clone());
    check(copy && copy->fast_equals(*plan) && copy->hash_code()==plan->hash_code() && copy->same_result(*plan),"BHJ fields and config survive copy");
    auto prepared=x::EnsureRequirements().apply(plan);
    check(dynamic_cast<const x::BroadcastExchangeExec *>(prepared->children()[1].get()) && prepared->children()[0]==left && x::ValidateRequirements::validate(*prepared),"BHJ required hashed mode creates broadcast without changing streamed input");
    auto anti=std::make_shared<j::BroadcastHashJoinExec>(Exprs{a},Exprs{b},std::make_shared<c::LeftAnti>(),c::BuildRight,std::nullopt,left,right,true);
    auto anti_mode=std::dynamic_pointer_cast<const j::HashedRelationBroadcastMode>(std::dynamic_pointer_cast<const c::BroadcastDistribution>(anti->required_child_distribution()[1])->mode());
    check(anti_mode && anti_mode->is_null_aware() && anti->output_partitioning()==left->output_partitioning(),"NAAJ flag survives required mode and streamed properties");
    rejects([&]{std::make_shared<j::BroadcastHashJoinExec>(Exprs{a,a},Exprs{b,c_key},std::make_shared<c::LeftAnti>(),c::BuildRight,std::nullopt,left,right,true);});
    rejects([&]{std::make_shared<j::BroadcastHashJoinExec>(Exprs{a},Exprs{b},inner,c::BuildRight,std::nullopt,left,right,true);});
    rejects([&]{std::make_shared<j::BroadcastHashJoinExec>(Exprs{a},Exprs{b},std::make_shared<c::LeftAnti>(),c::BuildLeft,std::nullopt,left,right,true);});
    rejects([&]{std::make_shared<j::BroadcastHashJoinExec>(Exprs{a},Exprs{b},std::make_shared<c::LeftAnti>(),c::BuildRight,std::make_shared<c::Literal>(duckdb::Value::BOOLEAN(true)),left,right,true);});
}
void broadcast_properties(){
    auto a=attr("a"),b=attr("b");auto left=leaf({a},std::make_shared<c::UnknownPartitioning>(7),asc({a}));
    auto right=leaf({b},std::make_shared<c::UnknownPartitioning>(9),asc({b}));
    std::vector<c::JoinType::Ptr> types{std::make_shared<c::Inner>(),std::make_shared<c::LeftOuter>(),std::make_shared<c::RightOuter>(),std::make_shared<c::FullOuter>(),
        std::make_shared<c::LeftSemi>(),std::make_shared<c::LeftAnti>(),std::make_shared<c::LeftSingle>(),std::make_shared<c::ExistenceJoin>(std::make_shared<c::AttributeReference>("exists",duckdb::LogicalType::BOOLEAN,false))};
    for(const auto &type:types)for(auto side:{c::BuildLeft,c::BuildRight}){
        auto condition=std::make_shared<c::Literal>(duckdb::Value::BOOLEAN(true));
        auto plan=std::make_shared<j::BroadcastNestedLoopJoinExec>(left,right,side,type,condition);
        const auto requirements=plan->required_child_distribution();const auto broadcast_index=side==c::BuildLeft?0:1;
        auto dist=std::dynamic_pointer_cast<const c::BroadcastDistribution>(requirements[broadcast_index]);
        check(dist && *dist->mode()==*c::IdentityBroadcastMode::instance() && dynamic_cast<const c::UnspecifiedDistribution *>(requirements[1-broadcast_index].get()),"BNLJ requires IdentityBroadcast only on build side");
        const bool preserves=dynamic_cast<const c::InnerLike *>(type.get()) || (dynamic_cast<const c::RightOuter *>(type.get()) && side==c::BuildLeft) ||
            (side==c::BuildRight && (dynamic_cast<const c::LeftOuter *>(type.get()) || dynamic_cast<const c::LeftSingle *>(type.get()) || dynamic_cast<const c::LeftSemi *>(type.get()) || dynamic_cast<const c::LeftAnti *>(type.get())));
        check(plan->output_partitioning()->num_partitions()==(preserves?(side==c::BuildRight?7:9):0) && plan->output_ordering().empty()!=preserves,
            "BNLJ source property cases retain only qualified streamed side");
        check(plan->left_keys().empty() && plan->right_keys().empty(),"BNLJ never invents equi-key fields");
        auto copy=std::dynamic_pointer_cast<const j::BroadcastNestedLoopJoinExec>(plan->clone());
        check(copy && copy->fast_equals(*plan) && copy->hash_code()==plan->hash_code() && copy->same_result(*plan) && copy->build_side()==side && copy->condition()==plan->condition(),"BNLJ fields survive copy/canonicalization");
        auto prepared=x::EnsureRequirements().apply(plan);
        check(dynamic_cast<const x::BroadcastExchangeExec *>(prepared->children()[broadcast_index].get()) && prepared->children()[1-broadcast_index]==(side==c::BuildLeft?right:left) &&
            x::ValidateRequirements::validate(*prepared),"BNLJ preparation creates broadcast and preserves multi-partition streamed input");
    }
    auto full=std::make_shared<j::BroadcastNestedLoopJoinExec>(left,right,c::BuildRight,std::make_shared<c::FullOuter>());
    check(full->output()[0]->nullable() && full->output()[1]->nullable(),"BNLJ full outer nullable-extends both outputs");
    auto outer=std::make_shared<j::BroadcastNestedLoopJoinExec>(left,right,c::BuildRight,std::make_shared<c::LeftOuter>());
    check(!outer->output()[0]->nullable() && outer->output()[1]->nullable(),"BNLJ left outer retains left attributes and extends right nullability");
    check(outer->simple_string_with_node_id().find("BuildRight")!=std::string::npos,"BNLJ source diagnostics include build side");
}
void cartesian_properties(){
    auto a=attr("a"),b=attr("b");auto left=leaf({a},std::make_shared<c::UnknownPartitioning>(7),asc({a}));
    auto right=leaf({b},std::make_shared<c::UnknownPartitioning>(9),asc({b}));
    auto condition=std::make_shared<c::Literal>(duckdb::Value::BOOLEAN(true));
    auto plan=std::make_shared<j::CartesianProductExec>(left,right,condition);
    check(plan->output()==Attrs({a,b}) && plan->left_keys().empty() && plan->right_keys().empty() && dynamic_cast<const c::Inner *>(plan->join_type().get()),"Cartesian source output, Inner type and no equi keys");
    check(plan->output_ordering().empty() && dynamic_cast<const c::UnknownPartitioning *>(plan->output_partitioning().get()) &&
        plan->output_partitioning()->num_partitions()==0,"Cartesian cannot inherit an input's distribution or order");
    for(const auto &dist:plan->required_child_distribution())check(dynamic_cast<const c::UnspecifiedDistribution *>(dist.get()),"Cartesian does not request Gather or co-partitioning");
    auto copy=std::dynamic_pointer_cast<const j::CartesianProductExec>(plan->clone());
    check(copy && copy->fast_equals(*plan) && copy->hash_code()==plan->hash_code() && copy->same_result(*plan),"Cartesian constructor copy and canonical identity");
    auto changed=std::dynamic_pointer_cast<const j::CartesianProductExec>(plan->transform_expressions_down([&](const c::Expression::Ptr &expr)->std::optional<c::Expression::Ptr>{if(expr==condition)return std::make_shared<c::Literal>(duckdb::Value::BOOLEAN(false));return {};}));
    check(changed && changed->condition()!=plan->condition() && changed->left()==left && changed->right()==right,"Cartesian optional condition participates in expression rewriting");
    auto no_condition=std::make_shared<j::CartesianProductExec>(left,right,std::nullopt);
    check(!no_condition->same_result(*plan) && no_condition->expressions().empty(),"absent condition remains an actual constructor distinction");
    auto prepared=x::EnsureRequirements().apply(plan);
    check(prepared==plan && x::ValidateRequirements::validate(*prepared) && prepared->children()[0]==left && prepared->children()[1]==right,
        "two multi-partition inputs remain uncoerced by EnsureRequirements");
    rejects([&]{plan->execute();});
}
void reordering(){
    auto a=attr("a"),b=attr("b"),aa=attr("aa"),bb=attr("bb");auto inner=std::make_shared<c::Inner>();
    x::EnsureRequirementsOptions options;options.num_shuffle_partitions=7;options.default_num_shuffle_partitions=7;
    x::EnsureRequirements rule(true,{},options);
    auto unknown=std::make_shared<c::UnknownPartitioning>(0);
    auto condition=std::make_shared<c::Literal>(duckdb::Value::BOOLEAN(true));
    auto left=leaf({a,b},hash({b,a})),right=leaf({aa,bb},unknown);
    auto smj=std::make_shared<j::SortMergeJoinExec>(Exprs{a,b},Exprs{aa,bb},inner,condition,left,right);
    auto result=std::dynamic_pointer_cast<const j::SortMergeJoinExec>(rule.apply(smj));
    check(result && result->left_keys()==Exprs({b,a}) && result->right_keys()==Exprs({bb,aa}) && result->condition()==smj->condition() &&
        x::ValidateRequirements::validate(*result),"left Hash reorders both key arrays before preparing requirements");
    auto lsort=std::dynamic_pointer_cast<const e::SortExec>(result->left());
    check(lsort && lsort->child()==left,"reorder avoids reshuffling an already compatible left input");
    auto hash_join=std::make_shared<j::ShuffledHashJoinExec>(Exprs{a,b},Exprs{aa,bb},inner,c::BuildLeft,condition,left,right,false,true);
    auto hresult=std::dynamic_pointer_cast<const j::ShuffledHashJoinExec>(rule.apply(hash_join));
    check(hresult && hresult->left_keys()==Exprs({b,a}) && hresult->right_keys()==Exprs({bb,aa}) && hresult->build_side()==c::BuildLeft &&
        hresult->condition()==hash_join->condition() && hresult->require_all_cluster_keys_for_distribution() &&
        x::ValidateRequirements::validate(*hresult) && hresult->left()==left,"SHJ reorders fields, retains options and does not add Sort");
    auto collection=std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a,b}),hash({a})});
    auto collected=leaf({a,b},collection);
    result=std::dynamic_pointer_cast<const j::SortMergeJoinExec>(rule.apply(std::make_shared<j::SortMergeJoinExec>(Exprs{b,a},Exprs{aa,bb},inner,std::nullopt,collected,right)));
    check(result->left_keys()==Exprs({a,b}) && result->right_keys()==Exprs({bb,aa}),"left Collection retains original first successful candidate order");
    auto direct_right=leaf({aa,bb},hash({aa,bb}));
    result=std::dynamic_pointer_cast<const j::SortMergeJoinExec>(rule.apply(std::make_shared<j::SortMergeJoinExec>(Exprs{b,a},Exprs{aa,bb},inner,std::nullopt,collected,direct_right)));
    check(result->left_keys()==Exprs({b,a}),"direct right Hash is tried before descending left Collection");
    auto right_collection=leaf({aa,bb},std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({bb,aa}),hash({aa})}));
    result=std::dynamic_pointer_cast<const j::SortMergeJoinExec>(rule.apply(std::make_shared<j::SortMergeJoinExec>(Exprs{a,b},Exprs{aa,bb},inner,std::nullopt,leaf({a,b},unknown),right_collection)));
    check(result->left_keys()==Exprs({b,a}) && result->right_keys()==Exprs({bb,aa}) && x::ValidateRequirements::validate(*result),"right Collection reorders corresponding left occurrences");
    auto failing_left=leaf({a,b},std::make_shared<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a})}));
    result=std::dynamic_pointer_cast<const j::SortMergeJoinExec>(rule.apply(std::make_shared<j::SortMergeJoinExec>(Exprs{a,b},Exprs{aa,bb},inner,std::nullopt,failing_left,right_collection)));
    check(result->left_keys()==Exprs({b,a}) && result->right_keys()==Exprs({bb,aa}) && x::ValidateRequirements::validate(*result),"failed left Collection permits right Collection fallback");
    auto repeated_left=leaf({a},hash({a,a})),one_right=leaf({aa,bb},hash({aa}));
    result=std::dynamic_pointer_cast<const j::SortMergeJoinExec>(rule.apply(std::make_shared<j::SortMergeJoinExec>(Exprs{a,a},Exprs{aa,bb},inner,std::nullopt,repeated_left,one_right)));
    check(result->left_keys()==Exprs({a,a}) && result->right_keys()==Exprs({aa,bb}) && x::ValidateRequirements::validate(*result),"SPARK-24495 repeated left keys never collapse distinct right occurrences");
    // SPARK-27485: failed duplicate multiplicity must not reuse one occurrence.
    auto dup_left=leaf({a,b},hash({a,b,a}));
    result=std::dynamic_pointer_cast<const j::SortMergeJoinExec>(rule.apply(std::make_shared<j::SortMergeJoinExec>(Exprs{a,b,b},Exprs{aa,bb,bb},inner,std::nullopt,dup_left,right)));
    check(result->left_keys()==Exprs({a,b,b}) && result->right_keys()==Exprs({aa,bb,bb}) && x::ValidateRequirements::validate(*result),"insufficient duplicate occurrences preserve original join keys and reshuffle");
    // Successful duplicate matching consumes the lowest still-unused position.
    auto dup=leaf({a,b},hash({b,a,a}));
    result=std::dynamic_pointer_cast<const j::SortMergeJoinExec>(rule.apply(std::make_shared<j::SortMergeJoinExec>(Exprs{a,b,a},Exprs{aa,bb,b},inner,std::nullopt,dup,right)));
    check(result->left_keys()==Exprs({b,a,a}) && result->right_keys()==Exprs({bb,aa,b}),"duplicate queues preserve occurrence pairing");
    auto random=std::make_shared<RandomFixture>();
    auto nondet=std::make_shared<j::SortMergeJoinExec>(Exprs{a,random},Exprs{aa,bb},inner,std::nullopt,leaf({a,b},hash({random,a})),right);
    auto guarded=std::dynamic_pointer_cast<const j::SortMergeJoinExec>(rule.apply(nondet));
    check(guarded->left_keys()==nondet->left_keys() && guarded->right_keys()==nondet->right_keys(),"nondeterministic key guard keeps original paired sequence");
}
}
int main(){try{properties();broadcast_hash_properties();broadcast_properties();cartesian_properties();reordering();std::cout<<"Concrete shuffled join planning contracts passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
