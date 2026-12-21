#include "gtest_runner.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/joins/broadcast_hash_join_exec.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/sort_exec.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include "lemo/catalyst/expressions/expression_set.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include <iostream>
#include "../../catalyst/tests/planner_conf_fixture.hpp"
namespace {
namespace c=lemo::catalyst; namespace e=lemo::execution; namespace j=e::joins; namespace x=e::exchange;
using Exprs=e::SparkPlan::Expressions; using Attrs=e::SparkPlan::Attributes;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class T, class... Args> auto make_node(Args &&...args) {
    auto access = c::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class F>void rejects(F f){try{f();}catch(const std::exception &){return;}throw std::runtime_error("expected rejection");}
auto attr(const char *name){return make_node<c::AttributeReference>(name,duckdb::LogicalType::INTEGER,false);}
c::SortOrder::Ordering asc(Exprs keys){c::SortOrder::Ordering result;for(auto &key:keys)result.push_back(make_node<c::SortOrder>(key,c::SortDirection::ascending()));return result;}
class Input final : public e::LeafExecNode {
    using StoredAttrs = std::vector<cppgc::Member<const c::Attribute>>;
    using StoredOrdering = std::vector<cppgc::Member<const c::SortOrder>>;
    struct GCArgs { GCBase base; std::tuple<StoredAttrs, cppgc::Member<const c::Partitioning>, StoredOrdering> fields; };
    friend struct lemo::catalyst::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attrs attrs, c::PartitioningPtr partitioning, c::SortOrder::Ordering ordering = {}) {
        auto stored_attrs = c::FieldCodec<Attrs>::store(access, attrs);
        auto stored_order = c::FieldCodec<c::SortOrder::Ordering>::store(access, ordering);
        return {prepare_base(access), {std::move(stored_attrs), access.member(partitioning), std::move(stored_order)}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attrs output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredAttrs>::read(access, fields_.get<0>()); }
    c::PartitioningPtr output_partitioning() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    c::SortOrder::Ordering output_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOrdering>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "Input"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { LeafExecNode::Trace(v); fields_.Trace(v); }
protected:
    Expressions expression_arguments() const override { auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children children) const override { check(children.empty(), "input leaf"); return make_node<Input>(output(), output_partitioning(), output_ordering()); }
    Ptr copy_with_expressions(Expressions es) const override { c::ExpressionFieldRewriter r(es); auto attrs = r.rewrite(output()); r.require_consumed(); return make_node<Input>(attrs, output_partitioning(), output_ordering()); }
    bool same_parameters(const e::SparkPlan &p) const override {
        const auto &other = static_cast<const Input &>(p); const auto attrs = output(), theirs = other.output();
        const auto own_order = output_ordering(), their_order = other.output_ordering();
        if (!(*output_partitioning() == *other.output_partitioning()) || attrs.size() != theirs.size() || own_order.size() != their_order.size()) return false;
        for (size_t i = 0; i < own_order.size(); ++i) if (!own_order[i]->fast_equals(*their_order[i])) return false;
        for (size_t i = 0; i < attrs.size(); ++i) if (!attrs[i]->fast_equals(*theirs[i])) return false;
        return true;
    }
    size_t parameter_hash() const override { return static_cast<size_t>(output_partitioning()->num_partitions()); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("no data backend in property fixture"); }
private:
    c::PlanningFields<StoredAttrs, cppgc::Member<const c::Partitioning>, StoredOrdering> fields_;
};

auto leaf(Attrs output,c::PartitioningPtr partitioning,c::SortOrder::Ordering ordering={}){return make_node<Input>(output,partitioning,ordering);}
auto hash(Exprs keys,int count=7){return make_node<c::HashPartitioning>(keys,count);}
void properties(){
    auto a=attr("a"),b=attr("b"),la=attr("la"),rb=attr("rb");
    auto lorder=make_node<c::SortOrder>(la,c::SortDirection::ascending(),Exprs{a});
    auto rorder=make_node<c::SortOrder>(rb,c::SortDirection::ascending(),Exprs{b});
    auto left=leaf({a,la},hash({a}),{lorder}),right=leaf({b,rb},hash({b}),{rorder});
    auto inner=make_node<c::Inner>();
    auto smj=make_node<j::SortMergeJoinExec>(Exprs{a},Exprs{b},inner,std::nullopt,left,right);
    check(smj->node_name()=="SortMergeJoin","source TreeNode strips Exec suffix");
    auto ordering=smj->output_ordering();
    check(ordering.size()==1 && ordering[0]->child()==a && ordering[0]->direction()==c::SortDirection::ascending() &&
        ordering[0]->null_ordering()==c::NullOrdering::nulls_first(),"SMJ primary key ASC NULL FIRST");
    auto equivalent=c::ExpressionSet(ordering[0]->same_order_expressions());
    check(equivalent.contains(la) && equivalent.contains(rb) && equivalent.contains(b),"inner SMJ preserves full equivalent ordering from both sides");
    check(c::SortOrder::ordering_satisfies(ordering,asc({b})) && x::ValidateRequirements::validate(*smj),"SMJ output satisfies right keys and child requirements");
    const auto candidates = make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({la}), hash({a})});
    const auto chained = make_node<j::SortMergeJoinExec>(Exprs{a}, Exprs{b}, inner, std::nullopt,
        leaf({a,la}, candidates, {lorder}), right);
    auto access = c::CurrentAccess::get();
    for (const auto &key : Exprs{a,b,la}) {
        const auto distribution = make_node<c::ClusteredDistribution>(Exprs{key});
        const auto prepared = make_node<x::EnsureRequirements>(true, distribution)->apply(chained);
        const auto exchange = access.cast<const x::ShuffleExchangeExec>(prepared);
        check(bool(exchange)==(key==la), "SMJ must reuse only its currently certified route keys");
        if (exchange) check(exchange->output_partitioning()->satisfies(*distribution),
            "SMJ fallback must establish the requested route");
    }
    auto unsorted=make_node<j::SortMergeJoinExec>(Exprs{a},Exprs{b},inner,std::nullopt,leaf({a},hash({a})),leaf({b},hash({b})));
    auto fallback=unsorted->output_ordering()[0];
    check(fallback->child()==a && c::ExpressionSet(fallback->same_order_expressions()).contains(b),"SMJ required ordering fallback still carries right equivalence");
    auto full=make_node<j::SortMergeJoinExec>(Exprs{a},Exprs{b},make_node<c::FullOuter>(),std::nullopt,left,right);
    check(full->output_ordering().empty() && full->output()[0]->nullable() && full->output()[2]->nullable() &&
        dynamic_cast<const c::UnknownPartitioning *>(full->output_partitioning().operator->()),"full SMJ drops ordering and nullable-extends both sides");
    auto left_outer=make_node<j::SortMergeJoinExec>(Exprs{a},Exprs{b},make_node<c::LeftOuter>(),std::nullopt,left,right);
    check(left_outer->output_ordering()[0]->child()==a && !c::ExpressionSet(left_outer->output_ordering()[0]->same_order_expressions()).contains(b),"outer SMJ cannot retain null-extended side ordering");
    const auto right_outer = make_node<j::SortMergeJoinExec>(Exprs{a}, Exprs{b},
        make_node<c::RightOuter>(), std::nullopt, left, right);
    const auto check_outer_route = [&](const auto &join, const auto &preserved_key) {
        for (const auto &key : join->output()) {
            const auto distribution = make_node<c::ClusteredDistribution>(Exprs{key});
            const auto prepared = make_node<x::EnsureRequirements>(true, distribution)->apply(join);
            const auto exchange = access.cast<const x::ShuffleExchangeExec>(prepared);
            check(bool(exchange) == !key->semantic_equals(*preserved_key),
                "outer SMJ must shuffle unless the requested key is its preserved route");
            check(prepared->output_partitioning()->satisfies(*distribution),
                "outer SMJ must satisfy the downstream route after preparation");
        }
    };
    check_outer_route(left_outer, a);
    check_outer_route(right_outer, b);
    auto single=make_node<j::SortMergeJoinExec>(Exprs{a},Exprs{b},make_node<c::LeftSingle>(),std::nullopt,left,right);
    rejects([&]{single->output_ordering();});
    auto hash_outer=make_node<j::ShuffledHashJoinExec>(Exprs{a},Exprs{b},make_node<c::LeftOuter>(),c::BuildLeft,std::nullopt,left,right);
    check(hash_outer->output_ordering().empty() && hash_outer->output_partitioning()==left->output_partitioning() && !hash_outer->output()[0]->nullable() &&
        hash_outer->output()[2]->nullable(),"SHJ uses ShuffledJoin output/partitioning and drops outer build ordering");
    auto hash_inner=make_node<j::ShuffledHashJoinExec>(Exprs{a},Exprs{b},inner,c::BuildRight,std::nullopt,left,right);
    check(hash_inner->output_ordering()==left->output_ordering() && dynamic_cast<const c::PartitioningCollection *>(hash_inner->output_partitioning().operator->()),"SHJ streamed order plus both-side inner partitioning");
    auto hash_full=make_node<j::ShuffledHashJoinExec>(Exprs{a},Exprs{b},make_node<c::FullOuter>(),c::BuildRight,std::nullopt,left,right);
    check(hash_full->output_ordering().empty() && hash_full->output()[0]->nullable() && hash_full->output()[2]->nullable(),"full SHJ does not enter HashJoin output rejection path");
    auto condition=make_node<c::Literal>(duckdb::Value::BOOLEAN(true));
    auto skew=make_node<j::ShuffledHashJoinExec>(Exprs{a},Exprs{b},inner,c::BuildLeft,condition,left,right,true,true);
    auto copied=c::CurrentAccess::get().cast<const j::ShuffledHashJoinExec>(skew->clone());
    check(copied && copied->fast_equals(*skew) && copied->hash_code()==skew->hash_code() && copied->build_side()==c::BuildLeft &&
        copied->is_skew_join() && copied->require_all_cluster_keys_for_distribution() && copied->condition()==skew->condition(),"SHJ constructor fields survive clone");
    check(dynamic_cast<const c::UnspecifiedDistribution *>(copied->required_child_distribution()[0].operator->()) && copied->node_name()=="ShuffledHashJoin(skew=true)","skew source distribution and node name");
    auto rewritten=c::CurrentAccess::get().cast<const j::ShuffledHashJoinExec>(skew->transform_expressions_down([&](const c::Expression::Ptr &v)->std::optional<c::Expression::Ptr>{if(v==a)return la;return {};}));
    check(rewritten && rewritten->left_keys()[0]==la && rewritten->condition()==skew->condition() && rewritten->build_side()==c::BuildLeft,"SHJ expression rewrite retains boundaries and non-expression fields");
    auto smj_copy=c::CurrentAccess::get().cast<const j::SortMergeJoinExec>(smj->clone());
    check(smj_copy && smj_copy->same_result(*smj) && smj_copy->hash_code()==smj->hash_code(),"SMJ canonical and copy identity");
    auto exists=attr("ex\"ists");
    auto existence=make_node<j::ShuffledHashJoinExec>(Exprs{a},Exprs{b},make_node<c::ExistenceJoin>(exists),c::BuildRight,std::nullopt,left,right);
    check(existence->to_json().find("ex\\\"ists")!=std::string::npos,"diagnostic JoinType safely quotes existence attribute names");
    check(copied->as_code().find("BuildLeft")!=std::string::npos && copied->as_code().find(left->as_code())!=std::string::npos,
        "asCode includes constructor build side and child fields");
    rejects([&]{smj->execute();});rejects([&]{hash_inner->execute();});
}
class RandomFixture final : public c::NondeterministicExpression<c::LeafExpression> {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; };
    friend struct lemo::catalyst::NodeFactory<RandomFixture>;
    static GCArgs prepare(e::PlanningOwnerAccess &access) { return {capture_origin(), prepare_children(access, {})}; }
public:
    RandomFixture(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NondeterministicExpression(access, std::move(args.origin), std::move(args.children)) {}
    bool nullable()const override{return false;} duckdb::LogicalType data_type()const override{return duckdb::LogicalType::INTEGER;}
    std::string node_name()const override{return "MetadataRandom";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    bool same_parameters(const c::Expression&)const override{return true;}size_t parameter_hash()const override{return 0;}
    Ptr copy_with_children(Children)const override{return make_node<RandomFixture>();}
};
void broadcast_hash_properties(){
    auto a=attr("a"),b=attr("b"),c_key=attr("c");
    auto left=leaf({a},hash({a,a})),right=leaf({b,c_key},make_node<c::UnknownPartitioning>(0));
    auto inner=make_node<c::Inner>();
    auto plan=make_node<j::BroadcastHashJoinExec>(Exprs{a,a},Exprs{b,c_key},inner,c::BuildRight,std::nullopt,left,right);
    auto mode=c::CurrentAccess::get().cast<const j::HashedRelationBroadcastMode>(c::CurrentAccess::get().cast<const c::BroadcastDistribution>(plan->required_child_distribution()[1])->mode());
    check(mode && mode->keys().size()==2 && !mode->is_null_aware() && c::CurrentAccess::get().cast<const c::BoundReference>(mode->keys()[0])->ordinal()==0 &&
        c::CurrentAccess::get().cast<const c::BoundReference>(mode->keys()[1])->ordinal()==1,"BHJ broadcast mode uses native typed build slots");
    check(*mode==*mode->canonicalized() && !(*mode==*make_node<j::HashedRelationBroadcastMode>(mode->keys(),true)),"hashed mode canonicalization and null-aware identity");
    auto expanded=c::CurrentAccess::get().cast<const c::PartitioningCollection>(plan->output_partitioning());
    check(expanded && expanded->partitionings().size()==8 && expanded->num_partitions()==7 && *expanded->partitionings()[0]==*left->output_partitioning(),"source lazy one-to-many expansion keeps original first and limit eight");
    check(plan->output_partitioning() == expanded, "repeated BHJ property reads reuse the expansion");
    auto a2=attr("a2");auto two_key_left=leaf({a,a2},hash({a,a2}));
    const std::vector<Exprs> expected_keys{{a,a2},{b,a2},{a,c_key},{b,c_key}};
    for(int limit=1;limit<=4;++limit){
        auto bounded=make_node<j::BroadcastHashJoinExec>(Exprs{a,a2},Exprs{b,c_key},inner,c::BuildRight,std::nullopt,two_key_left,right,false,j::BroadcastHashJoinOptions{limit});
        auto result=c::CurrentAccess::get().cast<const c::PartitioningCollection>(bounded->output_partitioning());
        check(result && result->partitionings().size()==static_cast<size_t>(limit),"upstream expansion limit prefix size");
        for(int i=0;i<limit;++i)check(*result->partitionings()[i]==*hash(expected_keys[i]),"BroadcastJoinSuite expansion prefix order");
    }
    auto nested_partitioning=make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a,a2}),
        make_node<c::RangePartitioning>(asc({a}),7),make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a2})}),make_node<c::UnknownPartitioning>(7)});
    auto nested_left=leaf({a,a2},nested_partitioning);
    auto nested_join=make_node<j::BroadcastHashJoinExec>(Exprs{a,a2},Exprs{b,c_key},inner,c::BuildRight,std::nullopt,nested_left,right);
    auto nested_result=c::CurrentAccess::get().cast<const c::PartitioningCollection>(nested_join->output_partitioning());
    check(nested_result && nested_result->partitionings().size()==7 && nested_result->partitionings()[4]==nested_partitioning->partitionings()[1] &&
        c::CurrentAccess::get().cast<const c::PartitioningCollection>(nested_result->partitionings()[5])->partitionings().size()==2,
        "nested collection structure and non-hash members preserved with per-hash expansion limits");
    auto disabled=make_node<j::BroadcastHashJoinExec>(Exprs{a,a},Exprs{b,c_key},inner,c::BuildRight,std::nullopt,left,right,false,j::BroadcastHashJoinOptions{0});
    check(disabled->output_partitioning()==left->output_partitioning(),"expansion off preserves correct streamed guarantee");
    auto copy=c::CurrentAccess::get().cast<const j::BroadcastHashJoinExec>(plan->clone());
    check(copy && copy->fast_equals(*plan) && copy->hash_code()==plan->hash_code() && copy->same_result(*plan),"BHJ fields and config survive copy");
    check(copy->output_partitioning() != expanded && *copy->output_partitioning() == *expanded,
        "a cloned BHJ computes its own equivalent partitioning");
    auto replaced = plan->with_new_children({two_key_left, right});
    auto changed = c::CurrentAccess::get().cast<const c::PartitioningCollection>(replaced->output_partitioning());
    check(changed && changed != expanded && *changed->partitionings().at(0) == *two_key_left->output_partitioning(),
        "a changed streamed child supplies the new partitioning");
    auto prepared=make_node<x::EnsureRequirements>()->apply(plan);
    check(dynamic_cast<const x::BroadcastExchangeExec *>(prepared->children()[1].operator->()) && prepared->children()[0]==left && x::ValidateRequirements::validate(*prepared),"BHJ required hashed mode creates broadcast without changing streamed input");
    auto anti=make_node<j::BroadcastHashJoinExec>(Exprs{a},Exprs{b},make_node<c::LeftAnti>(),c::BuildRight,std::nullopt,left,right,true);
    auto anti_mode=c::CurrentAccess::get().cast<const j::HashedRelationBroadcastMode>(c::CurrentAccess::get().cast<const c::BroadcastDistribution>(anti->required_child_distribution()[1])->mode());
    check(anti_mode && anti_mode->is_null_aware() && anti->output_partitioning()==left->output_partitioning(),"NAAJ flag survives required mode and streamed properties");
    rejects([&]{make_node<j::BroadcastHashJoinExec>(Exprs{a,a},Exprs{b,c_key},make_node<c::LeftAnti>(),c::BuildRight,std::nullopt,left,right,true);});
    rejects([&]{make_node<j::BroadcastHashJoinExec>(Exprs{a},Exprs{b},inner,c::BuildRight,std::nullopt,left,right,true);});
    rejects([&]{make_node<j::BroadcastHashJoinExec>(Exprs{a},Exprs{b},make_node<c::LeftAnti>(),c::BuildLeft,std::nullopt,left,right,true);});
    rejects([&]{make_node<j::BroadcastHashJoinExec>(Exprs{a},Exprs{b},make_node<c::LeftAnti>(),c::BuildRight,make_node<c::Literal>(duckdb::Value::BOOLEAN(true)),left,right,true);});
}
void broadcast_properties(){
    auto a=attr("a"),b=attr("b");auto left=leaf({a},make_node<c::UnknownPartitioning>(7),asc({a}));
    auto right=leaf({b},make_node<c::UnknownPartitioning>(9),asc({b}));
    std::vector<c::JoinType::Ptr> types{make_node<c::Inner>(),make_node<c::LeftOuter>(),make_node<c::RightOuter>(),make_node<c::FullOuter>(),
        make_node<c::LeftSemi>(),make_node<c::LeftAnti>(),make_node<c::LeftSingle>(),make_node<c::ExistenceJoin>(make_node<c::AttributeReference>("exists",duckdb::LogicalType::BOOLEAN,false))};
    for(const auto &type:types)for(auto side:{c::BuildLeft,c::BuildRight}){
        auto condition=make_node<c::Literal>(duckdb::Value::BOOLEAN(true));
        auto plan=make_node<j::BroadcastNestedLoopJoinExec>(left,right,side,type,condition);
        const auto requirements=plan->required_child_distribution();const auto broadcast_index=side==c::BuildLeft?0:1;
        auto dist=c::CurrentAccess::get().cast<const c::BroadcastDistribution>(requirements[broadcast_index]);
        check(dist && *dist->mode()==*c::IdentityBroadcastMode::instance() && dynamic_cast<const c::UnspecifiedDistribution *>(requirements[1-broadcast_index].operator->()),"BNLJ requires IdentityBroadcast only on build side");
        const bool preserves=dynamic_cast<const c::InnerLike *>(type.operator->()) || (dynamic_cast<const c::RightOuter *>(type.operator->()) && side==c::BuildLeft) ||
            (side==c::BuildRight && (dynamic_cast<const c::LeftOuter *>(type.operator->()) || dynamic_cast<const c::LeftSingle *>(type.operator->()) || dynamic_cast<const c::LeftSemi *>(type.operator->()) || dynamic_cast<const c::LeftAnti *>(type.operator->())));
        check(plan->output_partitioning()->num_partitions()==(preserves?(side==c::BuildRight?7:9):0) && plan->output_ordering().empty()!=preserves,
            "BNLJ source property cases retain only qualified streamed side");
        check(plan->left_keys().empty() && plan->right_keys().empty(),"BNLJ never invents equi-key fields");
        auto copy=c::CurrentAccess::get().cast<const j::BroadcastNestedLoopJoinExec>(plan->clone());
        check(copy && copy->fast_equals(*plan) && copy->hash_code()==plan->hash_code() && copy->same_result(*plan) && copy->build_side()==side && copy->condition()==plan->condition(),"BNLJ fields survive copy/canonicalization");
        auto prepared=make_node<x::EnsureRequirements>()->apply(plan);
        check(dynamic_cast<const x::BroadcastExchangeExec *>(prepared->children()[broadcast_index].operator->()) && prepared->children()[1-broadcast_index]==(side==c::BuildLeft?right:left) &&
            x::ValidateRequirements::validate(*prepared),"BNLJ preparation creates broadcast and preserves multi-partition streamed input");
    }
    auto full=make_node<j::BroadcastNestedLoopJoinExec>(left,right,c::BuildRight,make_node<c::FullOuter>());
    check(full->output()[0]->nullable() && full->output()[1]->nullable(),"BNLJ full outer nullable-extends both outputs");
    auto outer=make_node<j::BroadcastNestedLoopJoinExec>(left,right,c::BuildRight,make_node<c::LeftOuter>());
    check(!outer->output()[0]->nullable() && outer->output()[1]->nullable(),"BNLJ left outer retains left attributes and extends right nullability");
    check(outer->simple_string_with_node_id().find("BuildRight")!=std::string::npos,"BNLJ source diagnostics include build side");

    const auto hash = make_node<c::HashPartitioning>(Exprs{a}, 7);
    const auto coalesced = make_node<c::CoalescedHashPartitioning>(hash,
        std::vector<c::CoalescedBoundary>{{0, 3}, {3, 7}});
    const auto range = make_node<c::RangePartitioning>(asc({a}), 7);
    const auto collection = make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash, range});
    const auto distribution = make_node<c::ClusteredDistribution>(Exprs{a});
    const auto prepare = make_node<x::EnsureRequirements>(true, distribution);
    for (const auto &partitioning : std::vector<c::PartitioningPtr>{hash, coalesced, range, collection}) {
        const auto stream = leaf({a}, partitioning, asc({a}));
        const auto join = make_node<j::BroadcastNestedLoopJoinExec>(stream, right, c::BuildRight, make_node<c::Inner>());
        check(!join->output_partitioning()->satisfies(*distribution) &&
            join->output_partitioning()->num_partitions() == partitioning->num_partitions() &&
            join->output_ordering() == stream->output_ordering(),
            "BNLJ must retain its count and order without claiming an unproved keyed route");
        const auto prepared = prepare->apply(join);
        const auto shuffle = c::CurrentAccess::get().cast<const x::ShuffleExchangeExec>(prepared);
        check(shuffle && c::CurrentAccess::get().cast<const c::HashPartitioning>(shuffle->output_partitioning()) &&
            shuffle->output_partitioning()->satisfies(*distribution) &&
            c::CurrentAccess::get().cast<const j::BroadcastNestedLoopJoinExec>(shuffle->child()),
            "EnsureRequirements must place a Hash Shuffle after the BNLJ");
    }
    const auto single = leaf({a}, c::SinglePartition::instance(), asc({a}));
    const auto single_join = make_node<j::BroadcastNestedLoopJoinExec>(single, right, c::BuildRight, make_node<c::Inner>());
    check(bool(c::CurrentAccess::get().cast<const j::BroadcastNestedLoopJoinExec>(prepare->apply(single_join))),
        "a complete single BNLJ partition needs no keyed Shuffle");
}
void cartesian_properties(){
    auto a=attr("a"),b=attr("b");auto left=leaf({a},make_node<c::UnknownPartitioning>(7),asc({a}));
    auto right=leaf({b},make_node<c::UnknownPartitioning>(9),asc({b}));
    auto condition=make_node<c::Literal>(duckdb::Value::BOOLEAN(true));
    auto plan=make_node<j::CartesianProductExec>(left,right,condition);
    check(plan->output()==Attrs({a,b}) && plan->left_keys().empty() && plan->right_keys().empty() && dynamic_cast<const c::Inner *>(plan->join_type().operator->()),"Cartesian source output, Inner type and no equi keys");
    check(plan->output_ordering().empty() && dynamic_cast<const c::UnknownPartitioning *>(plan->output_partitioning().operator->()) &&
        plan->output_partitioning()->num_partitions()==0,"Cartesian cannot inherit an input's distribution or order");
    for(const auto &dist:plan->required_child_distribution())check(dynamic_cast<const c::UnspecifiedDistribution *>(dist.operator->()),"Cartesian does not request Gather or co-partitioning");
    auto copy=c::CurrentAccess::get().cast<const j::CartesianProductExec>(plan->clone());
    check(copy && copy->fast_equals(*plan) && copy->hash_code()==plan->hash_code() && copy->same_result(*plan),"Cartesian constructor copy and canonical identity");
    auto changed=c::CurrentAccess::get().cast<const j::CartesianProductExec>(plan->transform_expressions_down([&](const c::Expression::Ptr &expr)->std::optional<c::Expression::Ptr>{if(expr==condition)return make_node<c::Literal>(duckdb::Value::BOOLEAN(false));return {};}));
    check(changed && changed->condition()!=plan->condition() && changed->left()==left && changed->right()==right,"Cartesian optional condition participates in expression rewriting");
    auto no_condition=make_node<j::CartesianProductExec>(left,right,std::nullopt);
    check(!no_condition->same_result(*plan) && no_condition->expressions().empty(),"absent condition remains an actual constructor distinction");
    auto prepared=make_node<x::EnsureRequirements>()->apply(plan);
    check(prepared==plan && x::ValidateRequirements::validate(*prepared) && prepared->children()[0]==left && prepared->children()[1]==right,
        "two multi-partition inputs remain uncoerced by EnsureRequirements");
    rejects([&]{plan->execute();});
}
void reordering(){
    auto a=attr("a"),b=attr("b"),aa=attr("aa"),bb=attr("bb");auto inner=make_node<c::Inner>();
    x::EnsureRequirementsOptions options;options.num_shuffle_partitions=7;options.default_num_shuffle_partitions=7;
    auto rule = make_node<x::EnsureRequirements>(true, x::EnsureRequirements::DistributionPtr{}, options);
    auto unknown=make_node<c::UnknownPartitioning>(0);
    auto condition=make_node<c::Literal>(duckdb::Value::BOOLEAN(true));
    auto left=leaf({a,b},hash({b,a})),right=leaf({aa,bb},unknown);
    auto smj=make_node<j::SortMergeJoinExec>(Exprs{a,b},Exprs{aa,bb},inner,condition,left,right);
    auto result=c::CurrentAccess::get().cast<const j::SortMergeJoinExec>(rule->apply(smj));
    check(result && result->left_keys()==Exprs({b,a}) && result->right_keys()==Exprs({bb,aa}) && result->condition()==smj->condition() &&
        x::ValidateRequirements::validate(*result),"left Hash reorders both key arrays before preparing requirements");
    auto lsort=c::CurrentAccess::get().cast<const e::SortExec>(result->left());
    check(lsort && lsort->child()==left,"reorder avoids reshuffling an already compatible left input");
    auto hash_join=make_node<j::ShuffledHashJoinExec>(Exprs{a,b},Exprs{aa,bb},inner,c::BuildLeft,condition,left,right,false,true);
    auto hresult=c::CurrentAccess::get().cast<const j::ShuffledHashJoinExec>(rule->apply(hash_join));
    check(hresult && hresult->left_keys()==Exprs({b,a}) && hresult->right_keys()==Exprs({bb,aa}) && hresult->build_side()==c::BuildLeft &&
        hresult->condition()==hash_join->condition() && hresult->require_all_cluster_keys_for_distribution() &&
        x::ValidateRequirements::validate(*hresult) && hresult->left()==left,"SHJ reorders fields, retains options and does not add Sort");
    auto collection=make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a,b}),hash({a})});
    auto collected=leaf({a,b},collection);
    result=c::CurrentAccess::get().cast<const j::SortMergeJoinExec>(rule->apply(make_node<j::SortMergeJoinExec>(Exprs{b,a},Exprs{aa,bb},inner,std::nullopt,collected,right)));
    check(result->left_keys()==Exprs({a,b}) && result->right_keys()==Exprs({bb,aa}),"left Collection retains original first successful candidate order");
    auto direct_right=leaf({aa,bb},hash({aa,bb}));
    result=c::CurrentAccess::get().cast<const j::SortMergeJoinExec>(rule->apply(make_node<j::SortMergeJoinExec>(Exprs{b,a},Exprs{aa,bb},inner,std::nullopt,collected,direct_right)));
    check(result->left_keys()==Exprs({b,a}),"direct right Hash is tried before descending left Collection");
    auto right_collection=leaf({aa,bb},make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({bb,aa}),hash({aa})}));
    result=c::CurrentAccess::get().cast<const j::SortMergeJoinExec>(rule->apply(make_node<j::SortMergeJoinExec>(Exprs{a,b},Exprs{aa,bb},inner,std::nullopt,leaf({a,b},unknown),right_collection)));
    check(result->left_keys()==Exprs({b,a}) && result->right_keys()==Exprs({bb,aa}) && x::ValidateRequirements::validate(*result),"right Collection reorders corresponding left occurrences");
    auto failing_left=leaf({a,b},make_node<c::PartitioningCollection>(std::vector<c::PartitioningPtr>{hash({a})}));
    result=c::CurrentAccess::get().cast<const j::SortMergeJoinExec>(rule->apply(make_node<j::SortMergeJoinExec>(Exprs{a,b},Exprs{aa,bb},inner,std::nullopt,failing_left,right_collection)));
    check(result->left_keys()==Exprs({b,a}) && result->right_keys()==Exprs({bb,aa}) && x::ValidateRequirements::validate(*result),"failed left Collection permits right Collection fallback");
    auto repeated_left=leaf({a},hash({a,a})),one_right=leaf({aa,bb},hash({aa}));
    result=c::CurrentAccess::get().cast<const j::SortMergeJoinExec>(rule->apply(make_node<j::SortMergeJoinExec>(Exprs{a,a},Exprs{aa,bb},inner,std::nullopt,repeated_left,one_right)));
    check(result->left_keys()==Exprs({a,a}) && result->right_keys()==Exprs({aa,bb}) && x::ValidateRequirements::validate(*result),"SPARK-24495 repeated left keys never collapse distinct right occurrences");
    // SPARK-27485: failed duplicate multiplicity must not reuse one occurrence.
    auto dup_left=leaf({a,b},hash({a,b,a}));
    result=c::CurrentAccess::get().cast<const j::SortMergeJoinExec>(rule->apply(make_node<j::SortMergeJoinExec>(Exprs{a,b,b},Exprs{aa,bb,bb},inner,std::nullopt,dup_left,right)));
    check(result->left_keys()==Exprs({a,b,b}) && result->right_keys()==Exprs({aa,bb,bb}) && x::ValidateRequirements::validate(*result),"insufficient duplicate occurrences preserve original join keys and reshuffle");
    // Successful duplicate matching consumes the lowest still-unused position.
    auto dup=leaf({a,b},hash({b,a,a}));
    result=c::CurrentAccess::get().cast<const j::SortMergeJoinExec>(rule->apply(make_node<j::SortMergeJoinExec>(Exprs{a,b,a},Exprs{aa,bb,b},inner,std::nullopt,dup,right)));
    check(result->left_keys()==Exprs({b,a,a}) && result->right_keys()==Exprs({bb,aa,b}),"duplicate queues preserve occurrence pairing");
    auto random=make_node<RandomFixture>();
    auto nondet=make_node<j::SortMergeJoinExec>(Exprs{a,random},Exprs{aa,bb},inner,std::nullopt,leaf({a,b},hash({random,a})),right);
    auto guarded=c::CurrentAccess::get().cast<const j::SortMergeJoinExec>(rule->apply(nondet));
    check(guarded->left_keys()==nondet->left_keys() && guarded->right_keys()==nondet->right_keys(),"nondeterministic key guard keeps original paired sequence");
}
}

TEST(SparkConcreteShuffledJoin, Properties) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        properties();
    });
    host.collect();
    host.close();
}

TEST(SparkConcreteShuffledJoin, BroadcastHashProperties) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        broadcast_hash_properties();
    });
    host.collect();
    host.close();
}

TEST(SparkConcreteShuffledJoin, BroadcastProperties) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        broadcast_properties();
    });
    host.collect();
    host.close();
}

TEST(SparkConcreteShuffledJoin, CartesianProperties) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        cartesian_properties();
    });
    host.collect();
    host.close();
}

TEST(SparkConcreteShuffledJoin, Reordering) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        reordering();
    });
    host.collect();
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
