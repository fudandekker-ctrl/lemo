#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/joins/shuffled_hash_join_exec.hpp"
#include "cspark/execution/joins/sort_merge_join_exec.hpp"
#include "cspark/execution/joins/cartesian_product_exec.hpp"
#include "cspark/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/execution/exchange/validate_requirements.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
#include <cctype>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace j=e::joins;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F f){try{f();}catch(const std::exception &){return;}throw std::runtime_error("expected provider failure");}
template<class F> void rejects_missing_provider(F action,const std::string &capability) {
    try { action(); } catch (const std::logic_error &error) {
        if (std::string(error.what()).find(capability) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("actual Join did not reject a missing native collaborator");
}
class StatsPlan final:public c::LeafNode {
public:
    StatsPlan(const char *name,int64_t bytes):attribute_(std::make_shared<c::AttributeReference>(name,duckdb::LogicalType::INTEGER)),bytes_(bytes){}
    Attributes output()const override{return {attribute_};}
    c::Statistics stats(const c::StatisticsOptions &)const override{if(fail)throw std::runtime_error("statistics unavailable");return c::Statistics(bytes_);}
    std::string node_name()const override{return "StatsPlan";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    bool fail=false;
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children cs)const override{check(cs.empty(),"leaf");return std::make_shared<StatsPlan>(attribute_->name().c_str(),bytes_);}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"leaf");return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &p)const override{return this==&p;}
    size_t parameter_hash()const override{return 0;}
private:c::AttributePtr attribute_;int64_t bytes_;
};
class Handler final:public c::HintErrorHandler {
public:
    std::vector<std::string> warnings;
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &)override{throw std::logic_error("unrelated hint callback");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)override{throw std::logic_error("unrelated hint callback");}
    void join_not_found_for_join_hint(const c::HintInfo &)override{throw std::logic_error("unrelated hint callback");}
    void join_hint_not_supported(const c::HintInfo &,const std::string &reason)override{warnings.push_back(reason);}
    void hint_overridden(const c::HintInfo &)override{throw std::logic_error("unrelated hint callback");}
};
auto defaults=[](const c::Expression::Ptr &key){check(key->data_type()==duckdb::LogicalType::INTEGER,"fixture type default");return std::make_shared<const c::Literal>(duckdb::Value::INTEGER(0));};
auto support=[](const c::Expression::Ptr &){return true;};
auto orderable=[](const c::Expression::Children &){return true;};
c::NativeComparisonBinding binding(){c::NativeComparisonBinding b;b.input_type=duckdb::LogicalType::INTEGER;b.consistent=true;b.volatile_expression=false;b.can_throw=false;b.null_intolerant=true;b.substitution_safe=true;return b;}
c::JoinHint lh(c::JoinStrategyHint h){return {c::HintInfo{h},{}};}
c::JoinHint rh(c::JoinStrategyHint h){return {{},c::HintInfo{h}};}
struct Fixture {
    std::shared_ptr<StatsPlan> left=std::make_shared<StatsPlan>("a",20000000),right=std::make_shared<StatsPlan>("b",1000);
    c::Expression::Ptr eq=std::make_shared<c::EqualTo>(left->output()[0],right->output()[0],binding());
    c::Expression::Ptr residual=std::make_shared<c::GreaterThan>(left->output()[0],right->output()[0],binding());
    c::Expression::Ptr full=std::make_shared<c::And>(eq,residual);
    auto join(c::JoinType::Ptr type=std::make_shared<c::Inner>(),c::JoinHint hint=c::JoinHint::NONE,bool equi=true)const{
        return std::make_shared<c::Join>(left,right,type,equi?full:residual,hint);
    }
};
e::SparkPlan::Ptr select(const e::JoinSelection &strategy,const c::LogicalPlan::Ptr &logical){auto result=strategy.apply(logical);check(result.size()==1,"exactly one source JoinSelection candidate");return result[0];}
template<class T>std::shared_ptr<const T> as(const e::SparkPlan::Ptr &p){auto result=std::dynamic_pointer_cast<const T>(p);check(bool(result),"unexpected selected join class");return result;}
void selection_order_and_conditions(){
    Fixture f;auto handler=std::make_shared<Handler>();e::JoinSelectionConfig config;
    e::JoinSelection automatic(config,defaults,support,orderable,handler);
    auto bhj=as<j::BroadcastHashJoinExec>(select(automatic,f.join()));
    check(bhj->build_side()==c::BuildRight && *bhj->condition()==f.residual,"BHJ gets residual only and smaller eligible side");
    check(as<e::PlanLater>(bhj->left())->plan()==f.left && as<e::PlanLater>(bhj->right())->plan()==f.right,"children deferred by source PlanLater identity");
    check(automatic.apply(f.left).empty(),"strategy does not own non-Join LP");
    auto sampled=std::make_shared<c::Sample>(0,0.000001,false,42,f.left);
    auto sampled_join=std::make_shared<c::Join>(sampled,f.right,std::make_shared<c::Inner>(),f.full,c::JoinHint::NONE);
    auto sampled_bhj=as<j::BroadcastHashJoinExec>(select(automatic,sampled_join));
    check(sampled_bhj->build_side()==c::BuildLeft && as<e::PlanLater>(sampled_bhj->left())->plan()==sampled,
        "source Sample estimate changes auto-broadcast smaller side while preserving deferred Sample LP");
    auto null_safe=std::make_shared<c::EqualNullSafe>(f.left->output()[0],f.right->output()[0],binding());
    auto null_safe_lp=std::make_shared<c::Join>(f.left,f.right,std::make_shared<c::Inner>(),null_safe,c::JoinHint::NONE);
    auto null_safe_bhj=as<j::BroadcastHashJoinExec>(select(automatic,null_safe_lp));
    check(null_safe_bhj->left_keys().size()==2 && null_safe_bhj->right_keys().size()==2 && !null_safe_bhj->condition(),"NULL-safe equi extractor supplies both source key pairs to strategy");
    // Explicit SHJ beats automatic BHJ; MERGE beats SHJ; BROADCAST beats MERGE.
    as<j::ShuffledHashJoinExec>(select(automatic,f.join(std::make_shared<c::Inner>(),rh(c::SHUFFLE_HASH))));
    as<j::SortMergeJoinExec>(select(automatic,f.join(std::make_shared<c::Inner>(),{c::HintInfo{c::SHUFFLE_HASH},c::HintInfo{c::SHUFFLE_MERGE}})));
    auto hinted=as<j::BroadcastHashJoinExec>(select(automatic,f.join(std::make_shared<c::Inner>(),{c::HintInfo{c::BROADCAST},c::HintInfo{c::SHUFFLE_MERGE}})));
    check(hinted->build_side()==c::BuildLeft,"explicit broadcast left bypasses automatic size threshold");
    auto both=as<j::BroadcastHashJoinExec>(select(automatic,f.join(std::make_shared<c::Inner>(),{c::HintInfo{c::BROADCAST},c::HintInfo{c::BROADCAST}})));
    check(both->build_side()==c::BuildRight,"dual broadcast chooses smaller side");
    auto product=as<j::CartesianProductExec>(select(automatic,f.join(std::make_shared<c::Inner>(),lh(c::SHUFFLE_REPLICATE_NL))));
    check(*product->condition()==f.full,"Cartesian fallback retains full ON, including extracted equality");
    config.join_selection.auto_broadcast_join_threshold=1;
    e::JoinSelection no_broadcast(config,defaults,support,orderable,handler);
    as<j::SortMergeJoinExec>(select(no_broadcast,f.join()));
    config.join_selection.prefer_sort_merge_join=false;
    config.join_selection.auto_broadcast_join_threshold=100;
    e::JoinSelection hash_small(config,defaults,support,orderable,handler);
    as<j::ShuffledHashJoinExec>(select(hash_small,f.join()));
    auto no_hash=[](const c::Expression::Ptr &){return false;};auto no_order=[](const c::Expression::Children &){return false;};
    e::JoinSelection merge_only(config,defaults,no_hash,orderable,handler);
    as<j::SortMergeJoinExec>(select(merge_only,f.join(std::make_shared<c::Inner>(),lh(c::BROADCAST))));
    e::JoinSelection no_hash_order(config,defaults,no_hash,no_order,handler);
    product=as<j::CartesianProductExec>(select(no_hash_order,f.join()));check(*product->condition()==f.full,"both type qualifications false retain full inner predicate");
    auto loop=as<j::BroadcastNestedLoopJoinExec>(select(no_hash_order,f.join(std::make_shared<c::FullOuter>())));
    check(*loop->condition()==f.full && loop->build_side()==c::BuildRight,"outer fallback retains full predicate and smaller side");
    // LeftSingle cannot use SMJ, even when orderable; source forces BuildRight fallback.
    config.join_selection.auto_broadcast_join_threshold=-1;config.join_selection.prefer_sort_merge_join=true;
    e::JoinSelection single(config,defaults,support,orderable,handler);
    loop=as<j::BroadcastNestedLoopJoinExec>(select(single,f.join(std::make_shared<c::LeftSingle>())));
    check(loop->build_side()==c::BuildRight,"single fallback required build side");
}
void diagnostic_and_non_equi(){
    Fixture f;auto h=std::make_shared<Handler>();e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    e::JoinSelection strategy(config,defaults,support,orderable,h);
    for(auto type:std::vector<c::JoinType::Ptr>{std::make_shared<c::LeftOuter>(),std::make_shared<c::LeftSemi>(),std::make_shared<c::LeftAnti>()}){
        h->warnings.clear();as<j::SortMergeJoinExec>(select(strategy,f.join(type,lh(c::BROADCAST))));
        auto sql=type->sql();std::transform(sql.begin(),sql.end(),sql.begin(),[](unsigned char ch){return static_cast<char>(std::tolower(ch));});
        check(h->warnings.size()==1 && h->warnings[0]=="build left for "+sql+" join","invalid broadcast side warns exactly once");
    }
    for(auto type:std::vector<c::JoinType::Ptr>{std::make_shared<c::LeftSemi>(),std::make_shared<c::LeftAnti>()}){
        h->warnings.clear();as<j::SortMergeJoinExec>(select(strategy,f.join(type,lh(c::SHUFFLE_HASH))));
        check(h->warnings.size()==1,"illegal left SHJ warns once");
    }
    h->warnings.clear();as<j::SortMergeJoinExec>(select(strategy,f.join(std::make_shared<c::RightOuter>(),rh(c::BROADCAST))));
    check(h->warnings.size()==1 && h->warnings[0]=="build right for right outer join","right outer diagnostic");
    for(auto hint:{c::SHUFFLE_HASH,c::SHUFFLE_MERGE,c::PREFER_SHUFFLE_HASH}){
        h->warnings.clear();auto loop=as<j::BroadcastNestedLoopJoinExec>(select(strategy,f.join(std::make_shared<c::LeftOuter>(),lh(hint),false)));
        check(h->warnings==std::vector<std::string>{"no equi-join keys"} && loop->build_side()==c::BuildRight,"non-equi illegal hint diagnostic then ordinary fallback");
        check(*loop->condition()==f.residual,"non-equi fallback retains original ON");
    }
    h->warnings.clear();auto loop=as<j::BroadcastNestedLoopJoinExec>(select(strategy,f.join(std::make_shared<c::LeftOuter>(),lh(c::BROADCAST),false)));
    check(loop->build_side()==c::BuildLeft && h->warnings.empty(),"non-equi broadcast hint allows opposite build side");
    as<j::CartesianProductExec>(select(strategy,f.join(std::make_shared<c::Inner>(),lh(c::SHUFFLE_REPLICATE_NL),false)));
    as<j::CartesianProductExec>(select(strategy,f.join(std::make_shared<c::Inner>(),c::JoinHint::NONE,false)));
    loop=as<j::BroadcastNestedLoopJoinExec>(select(strategy,f.join(std::make_shared<c::Inner>(),rh(c::NO_BROADCAST_AND_REPLICATION),false)));
    check(loop->build_side()==c::BuildLeft,"no replication disables Cartesian and forces opposite broadcast side");
    config.join_selection.auto_broadcast_join_threshold=100000000;
    e::JoinSelection both_small(config,defaults,support,orderable,h);
    loop=as<j::BroadcastNestedLoopJoinExec>(select(both_small,f.join(std::make_shared<c::RightOuter>(),c::JoinHint::NONE,false)));
    check(loop->build_side()==c::BuildLeft,"non-equi both small right outer prefers build left despite larger size");
    auto shj=as<j::ShuffledHashJoinExec>(select(both_small,f.join(std::make_shared<c::Inner>(),{c::HintInfo{c::SHUFFLE_HASH},c::HintInfo{c::SHUFFLE_HASH}})));
    check(shj->build_side()==c::BuildRight,"dual shuffled hash hints choose smaller");
}
class PhysicalInput final:public e::LeafExecNode {
public:
    explicit PhysicalInput(Attributes output):output_(std::move(output)){}
    Attributes output()const override{return output_;}
    c::PartitioningPtr output_partitioning()const override{return std::make_shared<c::UnknownPartitioning>(7);}
    std::string node_name()const override{return "FixtureInput";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children cs)const override{check(cs.empty(),"physical leaf");return std::make_shared<PhysicalInput>(output_);}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"physical leaf");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output_==static_cast<const PhysicalInput &>(other).output_;}
    size_t parameter_hash()const override{return output_.size();}
    BatchRDDPtr do_execute()const override{throw std::logic_error("fixture does not execute");}
private:Attributes output_;
};
class LeafStrategy final:public e::SparkStrategy {
public:Candidates apply(const c::LogicalPlan::Ptr &lp)const override{
    if(std::dynamic_pointer_cast<const StatsPlan>(lp))return {std::make_shared<PhysicalInput>(lp->output())};return {};
}};
class Planner final:public e::SparkPlanner {
public:std::vector<StrategyPtr> configured;std::vector<StrategyPtr> strategies()const override{return configured;}
};
void recursive_planner_preparation(){
    Fixture f;auto h=std::make_shared<Handler>();e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    config.require_all_cluster_keys=true;
    auto inner=f.join();auto third=std::make_shared<StatsPlan>("c",100000);
    auto condition=std::make_shared<c::EqualTo>(f.left->output()[0],third->output()[0],binding());
    auto root=std::make_shared<c::Join>(inner,third,std::make_shared<c::Inner>(),condition,c::JoinHint::NONE);
    auto planner=std::make_shared<Planner>();planner->configured={std::make_shared<e::JoinSelection>(config,defaults,support,orderable,h),std::make_shared<LeafStrategy>()};
    auto automatic=planner->plan(root).next();as<j::SortMergeJoinExec>(automatic);
    check(automatic->logical_link()==root,"nested automatic selection uses actual source size-only Join statistics");
    check(e::exchange::ValidateRequirements::validate(*e::exchange::EnsureRequirements().apply(automatic)),"nested automatic plans receive valid physical preparation");
    auto null_safe_inner=std::make_shared<c::Join>(f.left,f.right,std::make_shared<c::Inner>(),
        std::make_shared<c::EqualNullSafe>(f.left->output()[0],f.right->output()[0],binding()),c::JoinHint::NONE);
    auto null_safe_root=std::make_shared<c::Join>(null_safe_inner,third,std::make_shared<c::Inner>(),condition,c::JoinHint::NONE);
    auto null_safe_physical=planner->plan(null_safe_root).next();
    check(e::exchange::ValidateRequirements::validate(*e::exchange::EnsureRequirements().apply(null_safe_physical)),"same native default Literal factory reaches nested NULL-safe stats and key planning");
    root=std::make_shared<c::Join>(inner,third,std::make_shared<c::Inner>(),condition,rh(c::BROADCAST));
    auto physical=planner->plan(root).next();as<j::BroadcastHashJoinExec>(physical);
    check(physical->logical_link()==root,"real planner tags selected root with original LP");
    check(!physical->find([](const auto &node){return bool(std::dynamic_pointer_cast<const e::PlanLater>(node));}),"recursive planner replaces every deferred child");
    auto prepared=e::exchange::EnsureRequirements().apply(physical);
    check(e::exchange::ValidateRequirements::validate(*prepared),"selected nested joins receive valid distribution and order preparation");
    check(prepared->output().size()==3,"recursive planned output layout");
}
void null_aware_and_errors(){
    Fixture f;auto h=std::make_shared<Handler>();e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    auto anti=std::make_shared<c::Join>(f.left,f.right,std::make_shared<c::LeftAnti>(),std::make_shared<c::Or>(f.eq,std::make_shared<c::IsNull>(f.eq)),c::JoinHint::NONE);
    auto forbidden=[](const c::Expression::Ptr &)->bool{throw std::runtime_error("native type facts unavailable");};
    e::JoinSelection strategy(config,defaults,forbidden,orderable,h);
    auto plan=as<j::BroadcastHashJoinExec>(select(strategy,anti));check(plan->is_null_aware_anti_join() && !plan->condition() && plan->build_side()==c::BuildRight,"NAAJ separate branch bypasses normal hash eligibility and threshold");
    rejects([&]{select(strategy,f.join());});
    config.join_selection.optimize_null_aware_anti_join=false;
    e::JoinSelection disabled(config,defaults,support,orderable,h);
    auto loop=as<j::BroadcastNestedLoopJoinExec>(select(disabled,anti));check(loop->condition()==anti->condition(),"NAAJ off conserves full ordinary anti condition");
    f.left->fail=true;f.right->fail=true;
    auto hinted=as<j::BroadcastHashJoinExec>(select(disabled,f.join(std::make_shared<c::Inner>(),rh(c::BROADCAST))));
    check(hinted->build_side()==c::BuildRight,"chosen single-side explicit hint never reads statistics");
    rejects([&]{select(disabled,f.join());});
    f.left->fail=false;f.right->fail=false;
    const auto shuffled=f.join(std::make_shared<c::Inner>(),rh(c::SHUFFLE_HASH));
    e::JoinSelection minimal(config, {}, support, {}, {});
    check(minimal.apply(f.left).empty(), "missing unrelated Join providers leave a leaf unconsumed");
    as<j::ShuffledHashJoinExec>(select(minimal,shuffled));
    // Ordinary equi SHJ does not need a NULL-safe literal, SMJ orderability, or
    // a diagnostic handler when the actual hint/build side is valid.
    auto null_safe=std::make_shared<c::EqualNullSafe>(f.left->output()[0],f.right->output()[0],binding());
    auto null_safe_join=std::make_shared<c::Join>(f.left,f.right,std::make_shared<c::Inner>(),null_safe,rh(c::SHUFFLE_HASH));
    rejects_missing_provider([&] { select(minimal,null_safe_join); },"default Literal factory");
    rejects_missing_provider([&] { select(minimal,f.join()); },"native orderability");
    auto invalid_hint=f.join(std::make_shared<c::LeftOuter>(),lh(c::BROADCAST));
    rejects_missing_provider([&] { select(minimal,invalid_hint); },"hint diagnostic handler");
    auto non_equi=std::make_shared<c::Join>(f.left,f.right,std::make_shared<c::Inner>(),f.residual,rh(c::SHUFFLE_HASH));
    rejects_missing_provider([&] { select(minimal,non_equi); },"hint diagnostic handler");
    e::JoinSelection absent(config, {}, {}, {}, {});
    auto unrelated=std::make_shared<c::Project>(c::Project::ProjectList{},f.left);
    check(absent.apply(f.left).empty() && absent.apply(unrelated).empty(),
        "all missing Join providers leave unrelated leaves/Projects unconsumed");
    rejects_missing_provider([&] { select(absent,shuffled); },"hash/equality support provider");
    // Verify consumed defaults retain the original left/right source ordering
    // and expanded key pairs; they are not a type-independent placeholder.
    int literal_calls=0;
    auto actual_defaults=[&](const c::Expression::Ptr &key) { ++literal_calls;return defaults(key); };
    e::JoinSelection null_safe_supported(config,actual_defaults,support,{},{});
    auto expanded=as<j::ShuffledHashJoinExec>(select(null_safe_supported,null_safe_join));
    check(literal_calls==2 && expanded->left_keys().size()==2 && expanded->right_keys().size()==2,
        "NULL-safe extraction consumes two real typed defaults before SHJ selection");
    auto failed_order=[](const c::Expression::Children &)->bool { throw std::runtime_error("native ordering failure"); };
    e::JoinSelection order_failure(config,{},support,failed_order,h);
    as<j::ShuffledHashJoinExec>(select(order_failure,shuffled));
    rejects([&] { select(order_failure,f.join()); });

}
void internal_join_hint_diagnostic_laziness(){
    Fixture f;auto h=std::make_shared<Handler>();e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    e::JoinSelection strategy(config,defaults,support,orderable,h);
    auto mark=std::make_shared<c::AttributeReference>("exists",duckdb::LogicalType::BOOLEAN,false);
    auto type=std::make_shared<c::ExistenceJoin>(mark);
    auto hash=as<j::ShuffledHashJoinExec>(select(strategy,f.join(type,rh(c::SHUFFLE_HASH))));
    check(hash->build_side()==c::BuildRight&&h->warnings.empty(),"valid existence shuffle hint does not evaluate unrelated broadcast diagnostic SQL name");
    as<j::SortMergeJoinExec>(select(strategy,f.join(type,rh(c::SHUFFLE_MERGE))));
    check(h->warnings.empty(),"valid merge hint does not evaluate unused hash diagnostic SQL name");
    bool actual_invalid=false;
    try{select(strategy,f.join(type,lh(c::BROADCAST)));}catch(const std::logic_error &error){actual_invalid=std::string(error.what()).find("internal join type")!=std::string::npos;}
    check(actual_invalid,"a real invalid internal-type hint retains source diagnostic error instead of silently hiding it");
}

}
int main(){try{selection_order_and_conditions();diagnostic_and_non_equi();recursive_planner_preparation();null_aware_and_errors();internal_join_hint_diagnostic_laziness();std::cout<<"JoinSelection fixed-source contracts passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
