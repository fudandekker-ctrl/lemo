#include "gtest_runner.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/joins/shuffled_hash_join_exec.hpp"
#include "lemo/execution/joins/sort_merge_join_exec.hpp"
#include "lemo/execution/joins/cartesian_product_exec.hpp"
#include "lemo/execution/joins/broadcast_nested_loop_join_exec.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <iostream>
#include <cctype>
#include "managed_physical_fixture.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace j=e::joins;
using lemo::test::physical::make;using lemo::test::physical::cast;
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
    struct GCArgs { PreparedOrigin origin;PreparedChildren children;std::tuple<cppgc::Member<const c::Attribute>,int64_t,bool,std::optional<int64_t>> fields; };
    friend struct c::NodeFactory<StatsPlan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const char *name,int64_t bytes,std::optional<int64_t> rows={}){return {capture_origin(),prepare_children(access,{}),{access.member(make<c::AttributeReference>(name,duckdb::LogicalType::INTEGER)),bytes,false,rows}};}
public:
    StatsPlan(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafNode::Trace(visitor);fields_.Trace(visitor);}
    Attributes output()const override{return {attribute()};}
    c::Statistics stats(const c::StatisticsOptions &)const override{if(fail())throw std::runtime_error("statistics unavailable");auto result=c::Statistics(bytes());if(fields_.get<3>())result.row_count=c::BigInt(*fields_.get<3>());return result;}
    std::string node_name()const override{return "StatsPlan";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    bool &fail()const{return fields_.get<2>();}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children cs)const override{check(cs.empty(),"leaf");return make<StatsPlan>(attribute()->name().c_str(),bytes(),fields_.get<3>());}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"leaf");return copy_with_children({});}
    bool same_parameters(const c::LogicalPlan &p)const override{return this==&p;}
    size_t parameter_hash()const override{return 0;}
private:
 c::AttributePtr attribute()const{return c::CurrentAccess::get().local(fields_.get<0>());}
 int64_t bytes()const{return fields_.get<1>();}
 mutable c::PlanningFields<cppgc::Member<const c::Attribute>,int64_t,bool,std::optional<int64_t>> fields_;
};
class Handler final:public c::HintErrorHandler {
    struct GCArgs{};friend struct c::NodeFactory<Handler>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
    Handler(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:HintErrorHandler(access),fields_(std::make_tuple(std::vector<std::string>{})){}
    std::vector<std::string> &warnings()const{return fields_.get<0>();}
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &)const override{throw std::logic_error("unrelated hint callback");}
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &)const override{throw std::logic_error("unrelated hint callback");}
    void join_not_found_for_join_hint(const c::HintInfo &)const override{throw std::logic_error("unrelated hint callback");}
    void join_hint_not_supported(const c::HintInfo &,const std::string &reason)const override{warnings().push_back(reason);}
    void hint_overridden(const c::HintInfo &)const override{throw std::logic_error("unrelated hint callback");}
private:mutable c::PlanningFields<std::vector<std::string>> fields_;
};
enum class LiteralMode { Missing, Normal, Count };
enum class Eligibility { Missing, Yes, No, Throw };
auto defaults=LiteralMode::Normal;auto support=Eligibility::Yes;auto orderable=Eligibility::Yes;
class Backend final:public e::SparkPlannerBackend {
    struct GCArgs{std::tuple<LiteralMode,Eligibility,Eligibility,cppgc::Member<const c::HintErrorHandler>,int,bool,bool> fields;};
    friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,LiteralMode literal,Eligibility hash,Eligibility order,e::PlanningBorrow<const c::HintErrorHandler> hint,bool allow_hash_existence=true,
            bool outer_build_tracking=true) {
        return {{literal,hash,order,access.member(hint),0,allow_hash_existence,outer_build_tracking}};
    }
public:
    Backend(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlannerBackend(access),fields_(std::move(args.fields)){}
    e::SparkPlan::Ptr make_aggregate(e::aggregate::AggregateExecRequest)const override{throw std::logic_error("AggUtils requires an explicit native aggregate node factory");}
    c::Expression::Ptr normalize_key(const c::Expression::Ptr &key)const override{return key;}
    e::PlanningBorrow<const c::Literal> default_literal(const c::Expression::Ptr &key)const override{
        if(fields_.get<0>()==LiteralMode::Missing)throw std::logic_error("default Literal factory");
        if(fields_.get<0>()==LiteralMode::Count)++fields_.get<4>();
        check(key->data_type()==duckdb::LogicalType::INTEGER,"fixture type default");return make<c::Literal>(duckdb::Value::INTEGER(0));
    }
    bool hash_key_supported(const c::Expression::Ptr &)const override{
        switch(fields_.get<1>()){case Eligibility::Missing:throw std::logic_error("hash/equality support provider");case Eligibility::Throw:throw std::runtime_error("native type facts unavailable");case Eligibility::Yes:return true;case Eligibility::No:return false;}throw std::logic_error("unknown hash mode");
    }
    bool supports_outer_build_tracking() const override { return fields_.get<6>(); }
    bool supports_hash_existence_join() const override { return fields_.get<5>(); }
    bool orderable_keys(const c::Expression::Children &)const override{
        switch(fields_.get<2>()){case Eligibility::Missing:throw std::logic_error("native orderability");case Eligibility::Throw:throw std::runtime_error("native ordering failure");case Eligibility::Yes:return true;case Eligibility::No:return false;}throw std::logic_error("unknown order mode");
    }
    e::PlanningBorrow<const c::HintErrorHandler> hint_error_handler()const override{return c::CurrentAccess::get().local(fields_.get<3>());}
    int literal_calls()const{return fields_.get<4>();}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlannerBackend::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<LiteralMode,Eligibility,Eligibility,cppgc::Member<const c::HintErrorHandler>,int,bool,bool> fields_;
};
auto make_backend(LiteralMode literal={},Eligibility hash={},Eligibility order={},e::PlanningBorrow<const c::HintErrorHandler> hint={}){return make<Backend>(literal,hash,order,hint);}
auto make_selection(e::JoinSelectionConfig config,LiteralMode literal={},Eligibility hash={},Eligibility order={},e::PlanningBorrow<const c::HintErrorHandler> hint={}){return make<e::JoinSelection>(config,make_backend(literal,hash,order,hint));}
c::NativeComparisonBinding binding(){c::NativeComparisonBinding b;b.input_type=duckdb::LogicalType::INTEGER;b.consistent=true;b.volatile_expression=false;b.can_throw=false;b.null_intolerant=true;b.substitution_safe=true;return b;}
c::JoinHint lh(c::JoinStrategyHint h){return {c::HintInfo{h},{}};}
c::JoinHint rh(c::JoinStrategyHint h){return {{},c::HintInfo{h}};}
struct Fixture {
    e::PlanningBorrow<const StatsPlan> left=make<StatsPlan>("a",20000000),right=make<StatsPlan>("b",1000);
    c::Expression::Ptr eq=make<c::EqualTo>(left->output()[0],right->output()[0],binding());
    c::Expression::Ptr residual=make<c::GreaterThan>(left->output()[0],right->output()[0],binding());
    c::Expression::Ptr full=make<c::And>(eq,residual);
    auto join(c::JoinType::Ptr type=make<c::Inner>(),c::JoinHint hint=c::JoinHint::NONE,bool equi=true)const{
        return make<c::Join>(left,right,type,equi?full:residual,hint);
    }
};
e::SparkPlan::Ptr select(e::PlanningBorrow<const e::JoinSelection> strategy,const c::LogicalPlan::Ptr &logical){auto result=strategy->apply(logical);check(result.size()==1,"exactly one source JoinSelection candidate");return result[0];}
template<class T>e::PlanningBorrow<const T> as(const e::SparkPlan::Ptr &p){auto result=cast<T>(p);check(bool(result),"unexpected selected join class");return result;}
void requested_strategy_configuration() {
    Fixture f;
    e::JoinSelectionConfig config;
    config.requested_strategy = e::RequestedJoinStrategy::Shuffle;
    as<j::ShuffledHashJoinExec>(select(make_selection(config,defaults,support,orderable),f.join()));
    as<j::CartesianProductExec>(select(make_selection(config,defaults,support,orderable),f.join(make<c::Inner>(),c::JoinHint::NONE,false)));
    config.requested_strategy = e::RequestedJoinStrategy::BroadcastRight;
    auto forced = as<j::BroadcastHashJoinExec>(select(make_selection(config,defaults,support,orderable),f.join()));
    check(forced->build_side() == c::BuildRight, "forced broadcast preserves the requested right build side");
    rejects([&] { select(make_selection(config,defaults,support,orderable),f.join(make<c::FullOuter>())); });
    config.requested_strategy = e::RequestedJoinStrategy::Auto;
    auto unknown = f.join(make<c::Inner>(), c::JoinHint::NONE, false);
    as<j::BroadcastNestedLoopJoinExec>(select(make_selection(config,defaults,support,orderable),unknown));
    config.non_equi_broadcast_max_rows = std::numeric_limits<uint64_t>::max();
    as<j::CartesianProductExec>(select(make_selection(config,defaults,support,orderable),unknown));
    auto known = make<StatsPlan>("known", 1000, std::numeric_limits<int64_t>::max());
    auto predicate = make<c::GreaterThan>(f.left->output()[0], known->output()[0], binding());
    auto large = make<c::Join>(f.left, known, make<c::Inner>(), predicate, c::JoinHint::NONE);
    as<j::BroadcastNestedLoopJoinExec>(select(make_selection(config,defaults,support,orderable),large));
    config.join_selection.auto_broadcast_join_threshold = -1;
    as<j::CartesianProductExec>(select(make_selection(config,defaults,support,orderable),large));
    config.requested_strategy = e::RequestedJoinStrategy::BroadcastRight;
    as<j::BroadcastNestedLoopJoinExec>(select(make_selection(config,defaults,support,orderable),unknown));
    as<j::BroadcastHashJoinExec>(select(make_selection(config,defaults,support,orderable),f.join()));
    config = e::JoinSelectionConfig{};
    config.non_equi_broadcast_max_rows = 10;
    as<j::CartesianProductExec>(select(make_selection(config,defaults,support,orderable),f.join(make<c::Inner>(),c::JoinHint::NONE,false)));
    for (const int64_t rows : {int64_t(0), int64_t(10), int64_t(11)}) {
        auto right = make<StatsPlan>("small",1000,rows);
        auto condition = make<c::GreaterThan>(f.left->output()[0],right->output()[0],binding());
        auto logical = make<c::Join>(f.left,right,make<c::Inner>(),condition,c::JoinHint::NONE);
        auto chosen = select(make_selection(config,defaults,support,orderable),logical);
        check(rows <= 10 ? bool(cast<j::BroadcastNestedLoopJoinExec>(chosen)) : bool(cast<j::CartesianProductExec>(chosen)),
            "automatic non-equi broadcast requires known row count within the inclusive cap");
        config.requested_strategy = e::RequestedJoinStrategy::BroadcastRight;
        check(as<j::BroadcastNestedLoopJoinExec>(select(make_selection(config,defaults,support,orderable),logical))->build_side() == c::BuildRight,
            "explicit right broadcast overrides the automatic row cap");
        config.requested_strategy = e::RequestedJoinStrategy::Auto;
    }
    config.non_equi_broadcast_max_rows = 0;
    for (const int64_t rows : {int64_t(0), int64_t(1)}) {
        auto right = make<StatsPlan>("zero-cap",1000,rows);
        auto condition = make<c::GreaterThan>(f.left->output()[0],right->output()[0],binding());
        auto logical = make<c::Join>(f.left,right,make<c::Inner>(),condition,c::JoinHint::NONE);
        auto chosen = select(make_selection(config,defaults,support,orderable),logical);
        check(rows == 0 ? bool(cast<j::BroadcastNestedLoopJoinExec>(chosen)) : bool(cast<j::CartesianProductExec>(chosen)),
            "zero automatic row cap admits known empty input only");
    }
}
void selection_order_and_conditions(){
    Fixture f;auto handler=make<Handler>();e::JoinSelectionConfig config;
    auto automatic=make_selection(config,defaults,support,orderable,handler);
    auto bhj=as<j::BroadcastHashJoinExec>(select(automatic,f.join()));
    check(bhj->build_side()==c::BuildRight && *bhj->condition()==f.residual,"BHJ gets residual only and smaller eligible side");
    check(as<e::PlanLater>(bhj->left())->plan()==f.left && as<e::PlanLater>(bhj->right())->plan()==f.right,"children deferred by source PlanLater identity");
    check(automatic->apply(f.left).empty(),"strategy does not own non-Join LP");
    auto sampled=make<c::Sample>(0,0.000001,false,42,f.left);
    auto sampled_join=make<c::Join>(sampled,f.right,make<c::Inner>(),f.full,c::JoinHint::NONE);
    auto sampled_bhj=as<j::BroadcastHashJoinExec>(select(automatic,sampled_join));
    check(sampled_bhj->build_side()==c::BuildLeft && as<e::PlanLater>(sampled_bhj->left())->plan()==sampled,
        "source Sample estimate changes auto-broadcast smaller side while preserving deferred Sample LP");
    auto null_safe=make<c::EqualNullSafe>(f.left->output()[0],f.right->output()[0],binding());
    auto null_safe_lp=make<c::Join>(f.left,f.right,make<c::Inner>(),null_safe,c::JoinHint::NONE);
    auto null_safe_bhj=as<j::BroadcastHashJoinExec>(select(automatic,null_safe_lp));
    check(null_safe_bhj->left_keys().size()==2 && null_safe_bhj->right_keys().size()==2 && !null_safe_bhj->condition(),"NULL-safe equi extractor supplies both source key pairs to strategy");
    // Explicit SHJ beats automatic BHJ; MERGE beats SHJ; BROADCAST beats MERGE.
    as<j::ShuffledHashJoinExec>(select(automatic,f.join(make<c::Inner>(),rh(c::SHUFFLE_HASH))));
    as<j::SortMergeJoinExec>(select(automatic,f.join(make<c::Inner>(),{c::HintInfo{c::SHUFFLE_HASH},c::HintInfo{c::SHUFFLE_MERGE}})));
    auto hinted=as<j::BroadcastHashJoinExec>(select(automatic,f.join(make<c::Inner>(),{c::HintInfo{c::BROADCAST},c::HintInfo{c::SHUFFLE_MERGE}})));
    check(hinted->build_side()==c::BuildLeft,"explicit broadcast left bypasses automatic size threshold");
    auto both=as<j::BroadcastHashJoinExec>(select(automatic,f.join(make<c::Inner>(),{c::HintInfo{c::BROADCAST},c::HintInfo{c::BROADCAST}})));
    check(both->build_side()==c::BuildRight,"dual broadcast chooses smaller side");
    auto product=as<j::CartesianProductExec>(select(automatic,f.join(make<c::Inner>(),lh(c::SHUFFLE_REPLICATE_NL))));
    check(*product->condition()==f.full,"Cartesian fallback retains full ON, including extracted equality");
    config.join_selection.auto_broadcast_join_threshold=1000;
    auto threshold=make_selection(config,defaults,support,orderable,handler);
    check(as<j::BroadcastHashJoinExec>(select(threshold,f.join()))->build_side()==c::BuildRight,
        "equijoin admits size-only statistics at the inclusive broadcast threshold");
    config.join_selection.auto_broadcast_join_threshold=999;
    auto below_threshold=make_selection(config,defaults,support,orderable,handler);
    auto merge=as<j::SortMergeJoinExec>(select(below_threshold,f.join()));
    check(merge->condition() && *merge->condition()==f.residual,
        "falling back below the broadcast threshold preserves the residual ON predicate");
    config.join_selection.auto_broadcast_join_threshold=1;
    auto no_broadcast=make_selection(config,defaults,support,orderable,handler);
    as<j::SortMergeJoinExec>(select(no_broadcast,f.join()));
    config.join_selection.prefer_sort_merge_join=false;
    config.join_selection.auto_broadcast_join_threshold=100;
    auto hash_small=make_selection(config,defaults,support,orderable,handler);
    as<j::ShuffledHashJoinExec>(select(hash_small,f.join()));
    auto no_hash=Eligibility::No;auto no_order=Eligibility::No;
    auto merge_only=make_selection(config,defaults,no_hash,orderable,handler);
    as<j::SortMergeJoinExec>(select(merge_only,f.join(make<c::Inner>(),lh(c::BROADCAST))));
    auto no_hash_order=make_selection(config,defaults,no_hash,no_order,handler);
    product=as<j::CartesianProductExec>(select(no_hash_order,f.join()));check(*product->condition()==f.full,"both type qualifications false retain full inner predicate");
    auto loop=as<j::BroadcastNestedLoopJoinExec>(select(no_hash_order,f.join(make<c::FullOuter>())));
    check(*loop->condition()==f.full && loop->build_side()==c::BuildRight,"outer fallback retains full predicate and smaller side");
    // LeftSingle cannot use SMJ, even when orderable; source forces BuildRight fallback.
    config.join_selection.auto_broadcast_join_threshold=-1;config.join_selection.prefer_sort_merge_join=true;
    auto single=make_selection(config,defaults,support,orderable,handler);
    loop=as<j::BroadcastNestedLoopJoinExec>(select(single,f.join(make<c::LeftSingle>())));
    check(loop->build_side()==c::BuildRight,"single fallback required build side");
}
void diagnostic_and_non_equi(){
    Fixture f;auto h=make<Handler>();e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    auto strategy=make_selection(config,defaults,support,orderable,h);
    for(auto type:std::vector<c::JoinType::Ptr>{make<c::LeftOuter>(),make<c::LeftSemi>(),make<c::LeftAnti>()}){
        h->warnings().clear();as<j::SortMergeJoinExec>(select(strategy,f.join(type,lh(c::BROADCAST))));
        auto sql=type->sql();std::transform(sql.begin(),sql.end(),sql.begin(),[](unsigned char ch){return static_cast<char>(std::tolower(ch));});
        check(h->warnings().size()==1 && h->warnings()[0]=="build left for "+sql+" join","invalid broadcast side warns exactly once");
    }
    for(auto type:std::vector<c::JoinType::Ptr>{make<c::LeftSemi>(),make<c::LeftAnti>()}){
        h->warnings().clear();as<j::SortMergeJoinExec>(select(strategy,f.join(type,lh(c::SHUFFLE_HASH))));
        check(h->warnings().size()==1,"illegal left SHJ warns once");
    }
    h->warnings().clear();as<j::SortMergeJoinExec>(select(strategy,f.join(make<c::RightOuter>(),rh(c::BROADCAST))));
    check(h->warnings().size()==1 && h->warnings()[0]=="build right for right outer join","right outer diagnostic");
    for(auto hint:{c::SHUFFLE_HASH,c::SHUFFLE_MERGE,c::PREFER_SHUFFLE_HASH}){
        h->warnings().clear();auto loop=as<j::BroadcastNestedLoopJoinExec>(select(strategy,f.join(make<c::LeftOuter>(),lh(hint),false)));
        check(h->warnings()==std::vector<std::string>{"no equi-join keys"} && loop->build_side()==c::BuildRight,"non-equi illegal hint diagnostic then ordinary fallback");
        check(*loop->condition()==f.residual,"non-equi fallback retains original ON");
    }
    h->warnings().clear();auto loop=as<j::BroadcastNestedLoopJoinExec>(select(strategy,f.join(make<c::LeftOuter>(),lh(c::BROADCAST),false)));
    check(loop->build_side()==c::BuildLeft && h->warnings().empty(),"non-equi broadcast hint allows opposite build side");
    as<j::CartesianProductExec>(select(strategy,f.join(make<c::Inner>(),lh(c::SHUFFLE_REPLICATE_NL),false)));
    as<j::CartesianProductExec>(select(strategy,f.join(make<c::Inner>(),c::JoinHint::NONE,false)));
    loop=as<j::BroadcastNestedLoopJoinExec>(select(strategy,f.join(make<c::Inner>(),rh(c::NO_BROADCAST_AND_REPLICATION),false)));
    check(loop->build_side()==c::BuildLeft,"no replication disables Cartesian and forces opposite broadcast side");
    config.join_selection.auto_broadcast_join_threshold=100000000;
    auto both_small=make_selection(config,defaults,support,orderable,h);
    loop=as<j::BroadcastNestedLoopJoinExec>(select(both_small,f.join(make<c::RightOuter>(),c::JoinHint::NONE,false)));
    check(loop->build_side()==c::BuildLeft,"non-equi both small right outer prefers build left despite larger size");
    auto shj=as<j::ShuffledHashJoinExec>(select(both_small,f.join(make<c::Inner>(),{c::HintInfo{c::SHUFFLE_HASH},c::HintInfo{c::SHUFFLE_HASH}})));
    check(shj->build_side()==c::BuildRight,"dual shuffled hash hints choose smaller");
}
class PhysicalInput final:public e::LeafExecNode {
    using StoredAttrs=c::FieldCodec<Attributes>::Stored;
    struct GCArgs{GCBase base;std::tuple<StoredAttrs> fields;};friend struct c::NodeFactory<PhysicalInput>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Attributes output){return {prepare_base(access),{c::FieldCodec<Attributes>::store(access,output)}};}
public:
    PhysicalInput(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{LeafExecNode::Trace(visitor);fields_.Trace(visitor);}
    Attributes output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredAttrs>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{return make<c::UnknownPartitioning>(7);}
    std::string node_name()const override{return "FixtureInput";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children cs)const override{check(cs.empty(),"physical leaf");return make<PhysicalInput>(output());}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"physical leaf");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const PhysicalInput &>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("fixture does not execute");}
private:c::PlanningFields<StoredAttrs> fields_;
};
class LeafStrategy final:public e::SparkStrategy {
 struct GCArgs{};friend struct c::NodeFactory<LeafStrategy>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:LeafStrategy(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:SparkStrategy(access){}
Candidates apply(const c::LogicalPlan::Ptr &lp)const override{
    if(cast<StatsPlan>(lp))return {make<PhysicalInput>(lp->output())};return {};
}};
class Planner final:public e::SparkPlanner {
 using StoredStrategies=c::FieldCodec<std::vector<StrategyPtr>>::Stored;
 struct GCArgs{};friend struct c::NodeFactory<Planner>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:
 Planner(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:SparkPlanner(access),fields_(std::make_tuple(StoredStrategies{})){}
 void configured(std::vector<StrategyPtr> values)const{auto access=c::CurrentAccess::get();fields_.get<0>()=c::FieldCodec<std::vector<StrategyPtr>>::store(access,values);}
 std::vector<StrategyPtr> strategies()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredStrategies>::read(access,fields_.get<0>());}
 void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<StoredStrategies> fields_;
};
void recursive_planner_preparation(){
    Fixture f;auto h=make<Handler>();e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    config.require_all_cluster_keys=true;
    auto inner=f.join();auto third=make<StatsPlan>("c",100000);
    auto condition=make<c::EqualTo>(f.left->output()[0],third->output()[0],binding());
    auto root=make<c::Join>(inner,third,make<c::Inner>(),condition,c::JoinHint::NONE);
    auto planner=make<Planner>();planner->configured({make_selection(config,defaults,support,orderable,h),make<LeafStrategy>()});
    auto automatic=planner->plan(root).next();as<j::SortMergeJoinExec>(automatic);
    check(automatic->logical_link()==root,"nested automatic selection uses actual source size-only Join statistics");
    check(e::exchange::ValidateRequirements::validate(*make<e::exchange::EnsureRequirements>()->apply(automatic)),"nested automatic plans receive valid physical preparation");
    auto null_safe_inner=make<c::Join>(f.left,f.right,make<c::Inner>(),
        make<c::EqualNullSafe>(f.left->output()[0],f.right->output()[0],binding()),c::JoinHint::NONE);
    auto null_safe_root=make<c::Join>(null_safe_inner,third,make<c::Inner>(),condition,c::JoinHint::NONE);
    auto null_safe_physical=planner->plan(null_safe_root).next();
    check(e::exchange::ValidateRequirements::validate(*make<e::exchange::EnsureRequirements>()->apply(null_safe_physical)),"same native default Literal factory reaches nested NULL-safe stats and key planning");
    root=make<c::Join>(inner,third,make<c::Inner>(),condition,rh(c::BROADCAST));
    auto physical=planner->plan(root).next();as<j::BroadcastHashJoinExec>(physical);
    check(physical->logical_link()==root,"real planner tags selected root with original LP");
    check(!physical->find([](const auto &node){return bool(cast<e::PlanLater>(node));}),"recursive planner replaces every deferred child");
    auto prepared=make<e::exchange::EnsureRequirements>()->apply(physical);
    check(e::exchange::ValidateRequirements::validate(*prepared),"selected nested joins receive valid distribution and order preparation");
    check(prepared->output().size()==3,"recursive planned output layout");
}
void null_aware_and_errors(){
    Fixture f;auto h=make<Handler>();e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    auto anti=make<c::Join>(f.left,f.right,make<c::LeftAnti>(),make<c::Or>(f.eq,make<c::IsNull>(f.eq)),c::JoinHint::NONE);
    auto forbidden=Eligibility::Throw;
    auto strategy=make_selection(config,defaults,forbidden,orderable,h);
    auto plan=as<j::BroadcastHashJoinExec>(select(strategy,anti));check(plan->is_null_aware_anti_join() && !plan->condition() && plan->build_side()==c::BuildRight,"NAAJ separate branch bypasses normal hash eligibility and threshold");
    rejects([&]{select(strategy,f.join());});
    config.join_selection.optimize_null_aware_anti_join=false;
    auto disabled=make_selection(config,defaults,support,orderable,h);
    auto loop=as<j::BroadcastNestedLoopJoinExec>(select(disabled,anti));check(loop->condition()==anti->condition(),"NAAJ off conserves full ordinary anti condition");
    f.left->fail()=true;f.right->fail()=true;
    auto hinted=as<j::BroadcastHashJoinExec>(select(disabled,f.join(make<c::Inner>(),rh(c::BROADCAST))));
    check(hinted->build_side()==c::BuildRight,"chosen single-side explicit hint never reads statistics");
    rejects([&]{select(disabled,f.join());});
    f.left->fail()=false;f.right->fail()=false;
    const auto shuffled=f.join(make<c::Inner>(),rh(c::SHUFFLE_HASH));
    auto minimal=make_selection(config, {}, support, {}, {});
    check(minimal->apply(f.left).empty(), "missing unrelated Join providers leave a leaf unconsumed");
    as<j::ShuffledHashJoinExec>(select(minimal,shuffled));
    // Ordinary equi SHJ does not need a NULL-safe literal, SMJ orderability, or
    // a diagnostic handler when the actual hint/build side is valid.
    auto null_safe=make<c::EqualNullSafe>(f.left->output()[0],f.right->output()[0],binding());
    auto null_safe_join=make<c::Join>(f.left,f.right,make<c::Inner>(),null_safe,rh(c::SHUFFLE_HASH));
    rejects_missing_provider([&] { select(minimal,null_safe_join); },"default Literal factory");
    rejects_missing_provider([&] { select(minimal,f.join()); },"native orderability");
    auto invalid_hint=f.join(make<c::LeftOuter>(),lh(c::BROADCAST));
    rejects_missing_provider([&] { select(minimal,invalid_hint); },"hint diagnostic handler");
    auto non_equi=make<c::Join>(f.left,f.right,make<c::Inner>(),f.residual,rh(c::SHUFFLE_HASH));
    rejects_missing_provider([&] { select(minimal,non_equi); },"hint diagnostic handler");
    auto absent=make_selection(config, {}, {}, {}, {});
    auto unrelated=make<c::Project>(c::Project::ProjectList{},f.left);
    check(absent->apply(f.left).empty() && absent->apply(unrelated).empty(),
        "all missing Join providers leave unrelated leaves/Projects unconsumed");
    rejects_missing_provider([&] { select(absent,shuffled); },"hash/equality support provider");
    // Verify consumed defaults retain the original left/right source ordering
    // and expanded key pairs; they are not a type-independent placeholder.
    auto literal_backend=make_backend(LiteralMode::Count,support);
    auto null_safe_supported=make<e::JoinSelection>(config,literal_backend);
    auto expanded=as<j::ShuffledHashJoinExec>(select(null_safe_supported,null_safe_join));
    check(literal_backend->literal_calls()==2 && expanded->left_keys().size()==2 && expanded->right_keys().size()==2,
        "NULL-safe extraction consumes two real typed defaults before SHJ selection");
    auto failed_order=Eligibility::Throw;
    auto order_failure=make_selection(config,{},support,failed_order,h);
    as<j::ShuffledHashJoinExec>(select(order_failure,shuffled));
    rejects([&] { select(order_failure,f.join()); });

}
void outer_loop_build_eligibility() {
    Fixture f;
    auto handler = make<Handler>();
    e::JoinSelectionConfig config;
    config.join_selection.auto_broadcast_join_threshold = 1000;
    const auto spark = make_selection(config, defaults, support, orderable, handler);
    const auto native = make<e::JoinSelection>(config, make<Backend>(defaults, support, orderable, handler, true, false));
    for (const bool left : {false, true}) {
        const c::JoinType::Ptr type = left ? c::JoinType::Ptr(make<c::LeftOuter>()) : make<c::RightOuter>();
        const auto input = [&](const c::JoinHint &hint) {
            return make<c::Join>(left ? f.right : f.left, left ? f.left : f.right, type, f.residual, hint);
        };
        const auto join = input(c::JoinHint::NONE);
        const auto preserved = left ? c::BuildLeft : c::BuildRight;
        check(as<j::BroadcastNestedLoopJoinExec>(select(spark, join))->build_side() == preserved,
            "only the preserved side fits the size threshold");
        const auto loop = as<j::BroadcastNestedLoopJoinExec>(select(native, join));
        check(loop->build_side() == (left ? c::BuildRight : c::BuildLeft) && *loop->condition() == f.residual,
            "without global tracking the preserved side must stream with the original ON");
        const auto hinted = input(left ? lh(c::BROADCAST) : rh(c::BROADCAST));
        check(as<j::BroadcastNestedLoopJoinExec>(select(native, hinted))->build_side() == preserved,
            "an explicit broadcast hint must not be silently reversed");
    }
}
void internal_join_hint_diagnostic_laziness(){
    Fixture f;auto h=make<Handler>();e::JoinSelectionConfig config;config.join_selection.auto_broadcast_join_threshold=-1;
    auto strategy=make_selection(config,defaults,support,orderable,h);
    auto mark=make<c::AttributeReference>("exists",duckdb::LogicalType::BOOLEAN,false);
    auto type=make<c::ExistenceJoin>(mark);
    auto hash=as<j::ShuffledHashJoinExec>(select(strategy,f.join(type,rh(c::SHUFFLE_HASH))));
    check(hash->build_side()==c::BuildRight&&h->warnings().empty(),"valid existence shuffle hint does not evaluate unrelated broadcast diagnostic SQL name");
    as<j::SortMergeJoinExec>(select(strategy,f.join(type,rh(c::SHUFFLE_MERGE))));
    check(h->warnings().empty(),"valid merge hint does not evaluate unused hash diagnostic SQL name");
    bool actual_invalid=false;
    try{select(strategy,f.join(type,lh(c::BROADCAST)));}catch(const std::logic_error &error){actual_invalid=std::string(error.what()).find("internal join type")!=std::string::npos;}
    check(actual_invalid,"a real invalid internal-type hint retains source diagnostic error instead of silently hiding it");

    const auto ordered_only = make<e::JoinSelection>(config, make<Backend>(defaults, support, orderable, h, false));
    for (const auto hint : {rh(c::SHUFFLE_HASH), rh(c::BROADCAST)}) {
        const auto merge = as<j::SortMergeJoinExec>(select(ordered_only, f.join(type, hint)));
        check(merge->condition() && *merge->condition() == f.residual,
            "ordered-only backend selects SMJ with the original residual ON");
    }
    const auto keyless = as<j::BroadcastNestedLoopJoinExec>(select(ordered_only, f.join(type, c::JoinHint::NONE, false)));
    check(keyless->build_side() == c::BuildRight, "keyless existence keeps the established complete-build path");
}

}

static int run_contract() {
    class TestingHost final : public lemo::sql::internal::SQLConfRuntime {
    public:
        bool is_scheduler_event_loop_thread() const override { return false; }
        bool is_testing() const override { return true; }
    };
    try {
        lemo::sql::internal::SQLConf::set_runtime(std::make_shared<TestingHost>());
        lemo::test::physical::owner_run([] {
            requested_strategy_configuration();
            selection_order_and_conditions();
            diagnostic_and_non_equi();
            recursive_planner_preparation();
            null_aware_and_errors();
            outer_loop_build_eligibility();
            internal_join_hint_diagnostic_laziness();
        });
        std::cout << "JoinSelection fixed-source contracts passed\n";
    } catch (const std::exception &error) {
        ADD_FAILURE() << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(SparkJoinSelection, JoinStrategySelectionAndInapplicableHints) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
