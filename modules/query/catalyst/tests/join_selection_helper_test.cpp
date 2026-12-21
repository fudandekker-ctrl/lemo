#include "gtest_runner.hpp"
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <limits>
#include <iostream>
namespace {
using namespace lemo::catalyst;
using H=JoinSelectionHelper;
void check(bool b,const char*m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected source/backend failure");}
template<class T,class... Args>auto make(Args &&...args){auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
class StatsPlan final:public LeafNode {
    using StoredStats=typename FieldCodec<Statistics>::Stored;
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;std::tuple<cppgc::Member<const AttributeReference>,StoredStats,int,bool>fields;};friend struct NodeFactory<StatsPlan>;
    static GCArgs prepare(PlanningOwnerAccess &access,std::string name,Statistics stats){auto attribute=make<AttributeReference>(std::move(name),duckdb::LogicalType::INTEGER);return {capture_origin(),prepare_children(access,{}),{access.member(attribute),FieldCodec<Statistics>::store(access,std::move(stats)),0,false}};}
    PlanningBorrow<const AttributeReference>attribute()const{auto access=CurrentAccess::get();return access.local(fields_.get<0>());}
    Statistics stored_stats()const{auto access=CurrentAccess::get();return FieldRead<StoredStats>::read(access,fields_.get<1>());}
public:
    StatsPlan(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{return {attribute()};}
    Statistics stats(const StatisticsOptions&)const override{++fields_.get<2>();if(fields_.get<3>())throw std::runtime_error("statistics unavailable");return stored_stats();}
    void set_fail()const{fields_.get<3>()=true;}
    std::string node_name()const override{return "StatsPlan";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children cs)const override{check(cs.empty(),"stats leaf");return make<StatsPlan>(attribute()->name(),stored_stats());}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"stats fixture expressions");return copy_with_children({});}
    bool same_parameters(const LogicalPlan&p)const override{return this==&p;}
    size_t parameter_hash()const override{return 0;}
private:mutable PlanningFields<cppgc::Member<const AttributeReference>,StoredStats,int,bool>fields_;
};
auto plan(const char*name,BigInt bytes,bool runtime=false){return make<StatsPlan>(name,Statistics(bytes,{}, {},runtime));}
auto join(PlanningBorrow<const StatsPlan>l,PlanningBorrow<const StatsPlan>r,JoinHint hint=JoinHint::NONE,JoinType::Ptr type=make<Inner>(),std::optional<Expression::Ptr>condition={}){return make<Join>(l,r,type,condition,hint);}
H::HashKeySupport hash_support(bool result){auto access=CurrentAccess::get();return H::HashKeySupport::make(access,std::tuple<bool>(result),[](PlanningOwnerAccess &,const std::tuple<bool>&values,const Expression::Ptr&){return std::get<0>(values);});}
JoinHint left_hint(JoinStrategyHint h){return {HintInfo{h},{}};}
JoinHint right_hint(JoinStrategyHint h){return {{},HintInfo{h}};}
void source_hint_matrix(){
    auto l=plan("a",20000000),r=plan("b",1000);JoinSelectionOptions options;
    check(H::get_broadcast_build_side(*join(l,r,left_hint(BROADCAST)),true,options)==BuildLeft,"source broadcast left hint");
    check(H::get_broadcast_build_side(*join(l,r,right_hint(BROADCAST)),true,options)==BuildRight,"source broadcast right hint");
    check(H::get_broadcast_build_side(*join(l,r,{HintInfo{BROADCAST},HintInfo{BROADCAST}}),true,options)==BuildRight,"both hints choose smaller");
    check(!H::get_broadcast_build_side(*join(l,r),true,options),"hint-only empty");
    check(H::get_broadcast_build_side(*join(l,r),false,options)==BuildRight,"source auto broadcast smaller right");
    check(!H::get_broadcast_build_side(*join(l,r,right_hint(NO_BROADCAST_HASH)),false,options),"source no broadcast hint");
    check(!H::get_broadcast_build_side(*join(l,r,right_hint(NO_BROADCAST_AND_REPLICATION)),false,options),"no replication also excludes auto broadcast");
    check(H::get_broadcast_build_side(*join(l,r,left_hint(BROADCAST)),false,options)==BuildRight,"size mode does not reinterpret explicit broadcast as size eligibility");
    for(auto side:{0,1,2}){
        JoinHint hint=side==0?left_hint(SHUFFLE_HASH):side==1?right_hint(SHUFFLE_HASH):JoinHint{HintInfo{SHUFFLE_HASH},HintInfo{SHUFFLE_HASH}};
        check(H::get_shuffle_hash_join_build_side(*join(l,r,hint),true,options)==(side==0?BuildLeft:BuildRight),"source shuffle hash hint matrix");
    }
    check(!H::get_shuffle_hash_join_build_side(*join(l,r),true,options),"empty shuffle hint-only");
    check(!H::get_shuffle_hash_join_build_side(*join(l,r,right_hint(SHUFFLE_HASH)),false,options),"ordinary SHUFFLE_HASH is not internal prefer hint in size mode");
    check(H::get_shuffle_hash_join_build_side(*join(l,r,left_hint(PREFER_SHUFFLE_HASH)),false,options)==BuildLeft,"internal prefer hint bypasses size/prefer SMJ checks");
    check(H::hint_to_prefer_shuffle_hash_join(left_hint(PREFER_SHUFFLE_HASH)) && H::hint_to_shuffle_hash_join(right_hint(SHUFFLE_HASH)) && H::hint_to_sort_merge_join(left_hint(SHUFFLE_MERGE)) && H::hint_to_shuffle_replicate_nl(right_hint(SHUFFLE_REPLICATE_NL)),"source union hint helpers");
    check(!H::hint_to_broadcast_left({HintInfo{},HintInfo{BROADCAST}}) && H::hint_to_broadcast_right({HintInfo{},HintInfo{BROADCAST}}),"empty hint info distinct from matching strategy");
    auto one_hint=join(l,r,left_hint(BROADCAST));l->set_fail();r->set_fail();
    check(H::get_broadcast_build_side(*one_hint,true,options)==BuildLeft,"one eligible hinted side avoids statistics access");
    rejects([&]{H::get_broadcast_build_side(*join(l,r,{HintInfo{BROADCAST},HintInfo{BROADCAST}}),true,options);});
}
void types_and_nested_loop(){
    struct Case{JoinType::Ptr type;bool bl,br,sl,sr,pl,pr;};
    auto exists=make<AttributeReference>("exists",duckdb::LogicalType::BOOLEAN);
    std::vector<Case> cases{
      {make<Inner>(),true,true,true,true,true,true},
      {make<Cross>(),true,true,true,true,false,false},
      {make<LeftOuter>(),false,true,true,true,false,true},
      {make<RightOuter>(),true,false,true,true,true,false},
      {make<FullOuter>(),false,false,true,true,false,false},
      {make<LeftSemi>(),false,true,false,true,true,true},
      {make<LeftAnti>(),false,true,false,true,false,false},
      {make<LeftSingle>(),false,true,false,true,false,false},
      {make<ExistenceJoin>(exists),false,true,false,true,false,false},
      {make<NaturalJoin>(make<Inner>()),false,false,false,false,false,false}};
    for(const auto&x:cases)check(H::can_build_broadcast_left(x.type)==x.bl && H::can_build_broadcast_right(x.type)==x.br && H::can_build_shuffled_hash_join_left(x.type)==x.sl && H::can_build_shuffled_hash_join_right(x.type)==x.sr && H::can_prune_left(x.type)==x.pl && H::can_prune_right(x.type)==x.pr,"source JoinType build/prune matrix");
    auto l=plan("a",1),r=plan("b",1);JoinSelectionOptions options;
    check(!H::get_broadcast_build_side(*join(l,r,{HintInfo{BROADCAST},HintInfo{BROADCAST}},make<FullOuter>()),true,options),"hint does not override unsupported build sides");
    check(H::get_smaller_side(*l,*r)==BuildRight,"equal sizes choose right");
    check(H::get_broadcast_nested_loop_join_build_side(left_hint(NO_BROADCAST_AND_REPLICATION),make<Inner>())==BuildRight,"not replicate left chooses right");
    check(H::get_broadcast_nested_loop_join_build_side(right_hint(NO_BROADCAST_AND_REPLICATION),make<Inner>())==BuildLeft,"not replicate right chooses left");
    check(H::get_broadcast_nested_loop_join_build_side(right_hint(NO_BROADCAST_AND_REPLICATION),make<LeftSingle>())==BuildRight,"LeftSingle takes source priority over right exclusion");
    check(H::get_broadcast_nested_loop_join_build_side({HintInfo{NO_BROADCAST_AND_REPLICATION},HintInfo{NO_BROADCAST_AND_REPLICATION}},make<Inner>())==BuildRight,"both exclusions retain source left-first priority");
    check(!H::get_broadcast_nested_loop_join_build_side(JoinHint::NONE,make<Inner>()),"no special nested-loop build choice");
}
void sizes_thresholds_and_bigints(){
    JoinSelectionOptions runtime;
    runtime.auto_broadcast_join_threshold = 4096;
    runtime.adaptive_auto_broadcast_join_threshold = 10LL << 20;
    auto small_side = plan("small_side", 5LL << 20, true);
    auto large_side = plan("large_side", 20LL << 20, true);
    auto candidate = join(large_side, small_side, JoinHint::NONE, make<Inner>(),
        make<EqualTo>(large_side->output()[0], small_side->output()[0]));
    check(!H::can_broadcast_by_size(*plan("initial", 5LL << 20), runtime) &&
        H::get_broadcast_build_side(*candidate, false, runtime) == BuildRight,
        "5 MiB runtime build side uses the adaptive threshold independently of the initial threshold");
    runtime.adaptive_auto_broadcast_join_threshold = 1LL << 20;
    check(!H::get_broadcast_build_side(*candidate, false, runtime), "1 MiB runtime cap excludes both sides");
    JoinSelectionOptions o;o.auto_broadcast_join_threshold=10;o.adaptive_auto_broadcast_join_threshold=20;
    check(H::can_broadcast_by_size(*plan("a",10),o) && !H::can_broadcast_by_size(*plan("a",11),o),"static broadcast inclusive bound");
    check(H::can_broadcast_by_size(*plan("a",20,true),o) && !H::can_broadcast_by_size(*plan("a",21,true),o),"runtime stats select adaptive threshold");
    o.adaptive_auto_broadcast_join_threshold.reset();check(!H::can_broadcast_by_size(*plan("a",11,true),o),"runtime threshold falls back to static");
    check(!H::can_broadcast_by_size(*plan("a",-1),o),"negative size not broadcastable");o.auto_broadcast_join_threshold=-1;check(!H::can_broadcast_by_size(*plan("a",0),o),"threshold -1 disables automatic broadcast");
    o.auto_broadcast_join_threshold=10;o.num_shuffle_partitions=2;o.prefer_sort_merge_join=false;
    check(!H::get_shuffle_hash_join_build_side(*join(plan("a",20),plan("b",1000)),false,o),"local map threshold strict less");
    check(H::get_shuffle_hash_join_build_side(*join(plan("a",19),plan("b",1000)),false,o)==BuildLeft,"local map threshold below bound");
    o.auto_broadcast_join_threshold=100;o.num_shuffle_partitions=1;
    check(H::get_shuffle_hash_join_build_side(*join(plan("a",10),plan("b",30)),false,o)==BuildLeft,"muchSmaller factor boundary inclusive");
    check(!H::get_shuffle_hash_join_build_side(*join(plan("a",10),plan("b",29)),false,o),"factor boundary outside");
    o.auto_broadcast_join_threshold=std::numeric_limits<int64_t>::max();o.num_shuffle_partitions=2;
    check(!H::get_shuffle_hash_join_build_side(*join(plan("a",0),plan("b",100)),false,o),"source Long product wrap is preserved without C++ UB");
    o.num_shuffle_partitions=1;o.shuffle_hash_join_factor=std::numeric_limits<int32_t>::max();
    BigInt small=std::numeric_limits<int64_t>::max();--small;const BigInt large=small*o.shuffle_hash_join_factor;
    check(H::get_shuffle_hash_join_build_side(*join(plan("a",small),plan("b",large)),false,o)==BuildLeft,"BigInt factor multiplication does not narrow or dangle");
    const BigInt enormous=BigInt(1)<<200;check(H::get_smaller_side(*plan("a",enormous),*plan("b",enormous+1))==BuildLeft,"arbitrary precision size selection");
    o.prefer_sort_merge_join=true;o.force_apply_shuffled_hash_join="true";o.testing=false;
    check(!H::get_shuffle_hash_join_build_side(*join(plan("a",1),plan("b",2)),false,o),"force switch cannot affect production mode");
    o.testing=true;check(H::get_shuffle_hash_join_build_side(*join(plan("a",1),plan("b",2)),false,o)==BuildLeft,"testing exact true enables force");
    o.force_apply_shuffled_hash_join="True";check(!H::get_shuffle_hash_join_build_side(*join(plan("a",1),plan("b",2)),false,o),"force switch is exact source string comparison");
}
auto patterns_and_backend_support(){
    auto access=CurrentAccess::get();
    auto l=plan("a",20000000),r=plan("b",1000);auto a=l->output()[0],b=r->output()[0];NativeComparisonBinding binding;
    binding.input_type=duckdb::LogicalType::INTEGER;binding.consistent=true;binding.volatile_expression=false;binding.can_throw=false;binding.null_intolerant=true;binding.substitution_safe=true;
    // Explicit type facts from the native-binding boundary, not a SQL value evaluator.
    auto eq=make<EqualTo>(a,b,binding);JoinSelectionOptions o;
    auto supported=hash_support(true),unsupported=hash_support(false);
    check(H::can_plan_as_broadcast_hash_join(*join(l,r,JoinHint::NONE,make<Inner>(),eq),o,{},supported),"equi auto broadcast eligibility");
    check(!H::can_plan_as_broadcast_hash_join(*join(l,r,right_hint(SHUFFLE_HASH),make<Inner>(),eq),o,{},supported),"hinted shuffle blocks source automatic broadcast predicate");
    check(H::can_plan_as_broadcast_hash_join(*join(l,r,right_hint(SHUFFLE_HASH),make<Inner>(),eq),o,{},unsupported),"source coarse predicate keeps noShufflePlannedBefore expression, not a global hash support gate");
    rejects([&]{H::can_plan_as_broadcast_hash_join(*join(l,r,JoinHint::NONE,make<Inner>(),eq),o,{},{});});
    rejects([&]{H::can_plan_as_broadcast_hash_join(*join(l,r,JoinHint::NONE,make<Inner>(),eq),o,{},H::HashKeySupport::make(access,std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Ptr&)->bool{throw std::runtime_error("hash facts unavailable");}));});
    auto condition=make<Or>(eq,make<IsNull>(eq));auto anti=join(l,r,JoinHint::NONE,make<LeftAnti>(),condition);
    auto extracted=ExtractSingleColumnNullAwareAntiJoin::unapply(*anti);check(extracted && extracted->first==Expression::Children{a} && extracted->second==Expression::Children{b},"source single-column null-aware anti pattern");
    o.auto_broadcast_join_threshold=-1;
    check(H::can_plan_as_broadcast_hash_join(*anti,o,{},{}),"null-aware anti predicate has its own source path, independent of auto broadcast threshold");
    auto unbound=make<EqualTo>(a,b);
    check(!ExtractSingleColumnNullAwareAntiJoin::unapply(*join(l,r,JoinHint::NONE,make<LeftAnti>(),make<Or>(unbound,make<IsNull>(unbound)))),"unbound equality does not bypass semantic determinism proof");
    o.optimize_null_aware_anti_join=false;check(!H::can_plan_as_broadcast_hash_join(*anti,o,{},{}),"null-aware optimization switch independent");
    auto rev=make<EqualTo>(b,a,binding);auto reversed=join(l,r,JoinHint::NONE,make<LeftAnti>(),make<Or>(rev,make<IsNull>(rev)));
    check(ExtractSingleColumnNullAwareAntiJoin::unapply(*reversed)->first[0]==a,"null-aware reverse orientation");
    check(!ExtractSingleColumnNullAwareAntiJoin::unapply(*join(l,r,JoinHint::NONE,make<Inner>(),condition)),"null-aware only LeftAnti");
    check(!ExtractSingleColumnNullAwareAntiJoin::unapply(*join(l,r,JoinHint::NONE,make<LeftAnti>(),make<Or>(make<IsNull>(eq),eq))),"no invented swapped OR match");
    auto wrong=make<EqualTo>(a,a,binding);check(!ExtractSingleColumnNullAwareAntiJoin::unapply(*join(l,r,JoinHint::NONE,make<LeftAnti>(),make<Or>(eq,make<IsNull>(wrong)))) ,"different equality does not match");
    return anti;
}
}

TEST(JoinSelectionHelper, SourceHintMatrix) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { source_hint_matrix(); });
}

TEST(JoinSelectionHelper, TypesAndNestedLoop) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { types_and_nested_loop(); });
}

TEST(JoinSelectionHelper, SizesThresholdsAndBigints) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { sizes_thresholds_and_bigints(); });
}

TEST(JoinSelectionHelper, PatternsAndBackendSupportAcrossCollection) {
    lemo::execution::PlanningHeapHost heap;auto root=heap.export_root([](PlanningOwnerAccess &){return patterns_and_backend_support();});heap.collect();heap.invoke([&](PlanningOwnerAccess &access){auto anti=access.borrow(root);auto keys=ExtractSingleColumnNullAwareAntiJoin::unapply(*anti);JoinSelectionOptions options;options.auto_broadcast_join_threshold=-1;check(keys && keys->first.size()==1 && keys->second.size()==1 && H::can_plan_as_broadcast_hash_join(*anti,options,{},{}),"Root retains native comparison, complete null-aware keys and original source selection across frames");});
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
