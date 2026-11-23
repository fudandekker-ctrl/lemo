#include "cspark/catalyst/optimizer/join_selection_helper.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include <limits>
#include <iostream>
namespace {
using namespace cspark::catalyst;
using H=JoinSelectionHelper;
void check(bool b,const char*m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected source/backend failure");}
class StatsPlan final:public LeafNode {
public:
    StatsPlan(const char*name,Statistics stats):attribute_(std::make_shared<AttributeReference>(name,duckdb::LogicalType::INTEGER)),stats_(std::move(stats)){}
    Attributes output()const override{return {attribute_};}
    Statistics stats(const StatisticsOptions&)const override{++reads;if(fail)throw std::runtime_error("statistics unavailable");return stats_;}
    std::string node_name()const override{return "StatsPlan";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    mutable int reads=0;bool fail=false;
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children cs)const override{check(cs.empty(),"stats leaf");return std::make_shared<StatsPlan>(attribute_->name().c_str(),stats_);}
    Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"stats fixture expressions");return copy_with_children({});}
    bool same_parameters(const LogicalPlan&p)const override{return this==&p;}
    size_t parameter_hash()const override{return 0;}
private:AttributePtr attribute_;Statistics stats_;
};
auto plan(const char*name,BigInt bytes,bool runtime=false){return std::make_shared<StatsPlan>(name,Statistics(bytes,{}, {},runtime));}
auto join(std::shared_ptr<StatsPlan>l,std::shared_ptr<StatsPlan>r,JoinHint hint=JoinHint::NONE,JoinType::Ptr type=std::make_shared<Inner>(),std::optional<Expression::Ptr>condition={}){return std::make_shared<Join>(l,r,type,condition,hint);}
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
    auto one_hint=join(l,r,left_hint(BROADCAST));l->fail=true;r->fail=true;
    check(H::get_broadcast_build_side(*one_hint,true,options)==BuildLeft,"one eligible hinted side avoids statistics access");
    rejects([&]{H::get_broadcast_build_side(*join(l,r,{HintInfo{BROADCAST},HintInfo{BROADCAST}}),true,options);});
}
void types_and_nested_loop(){
    struct Case{JoinType::Ptr type;bool bl,br,sl,sr,pl,pr;};
    auto exists=std::make_shared<AttributeReference>("exists",duckdb::LogicalType::BOOLEAN);
    std::vector<Case> cases{
      {std::make_shared<Inner>(),true,true,true,true,true,true},
      {std::make_shared<Cross>(),true,true,true,true,false,false},
      {std::make_shared<LeftOuter>(),false,true,true,true,false,true},
      {std::make_shared<RightOuter>(),true,false,true,true,true,false},
      {std::make_shared<FullOuter>(),false,false,true,true,false,false},
      {std::make_shared<LeftSemi>(),false,true,false,true,true,true},
      {std::make_shared<LeftAnti>(),false,true,false,true,false,false},
      {std::make_shared<LeftSingle>(),false,true,false,true,false,false},
      {std::make_shared<ExistenceJoin>(exists),false,true,false,true,false,false},
      {std::make_shared<NaturalJoin>(std::make_shared<Inner>()),false,false,false,false,false,false}};
    for(const auto&x:cases)check(H::can_build_broadcast_left(x.type)==x.bl && H::can_build_broadcast_right(x.type)==x.br && H::can_build_shuffled_hash_join_left(x.type)==x.sl && H::can_build_shuffled_hash_join_right(x.type)==x.sr && H::can_prune_left(x.type)==x.pl && H::can_prune_right(x.type)==x.pr,"source JoinType build/prune matrix");
    auto l=plan("a",1),r=plan("b",1);JoinSelectionOptions options;
    check(!H::get_broadcast_build_side(*join(l,r,{HintInfo{BROADCAST},HintInfo{BROADCAST}},std::make_shared<FullOuter>()),true,options),"hint does not override unsupported build sides");
    check(H::get_smaller_side(*l,*r)==BuildRight,"equal sizes choose right");
    check(H::get_broadcast_nested_loop_join_build_side(left_hint(NO_BROADCAST_AND_REPLICATION),std::make_shared<Inner>())==BuildRight,"not replicate left chooses right");
    check(H::get_broadcast_nested_loop_join_build_side(right_hint(NO_BROADCAST_AND_REPLICATION),std::make_shared<Inner>())==BuildLeft,"not replicate right chooses left");
    check(H::get_broadcast_nested_loop_join_build_side(right_hint(NO_BROADCAST_AND_REPLICATION),std::make_shared<LeftSingle>())==BuildRight,"LeftSingle takes source priority over right exclusion");
    check(H::get_broadcast_nested_loop_join_build_side({HintInfo{NO_BROADCAST_AND_REPLICATION},HintInfo{NO_BROADCAST_AND_REPLICATION}},std::make_shared<Inner>())==BuildRight,"both exclusions retain source left-first priority");
    check(!H::get_broadcast_nested_loop_join_build_side(JoinHint::NONE,std::make_shared<Inner>()),"no special nested-loop build choice");
}
void sizes_thresholds_and_bigints(){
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
void patterns_and_backend_support(){
    auto l=plan("a",20000000),r=plan("b",1000);auto a=l->output()[0],b=r->output()[0];NativeComparisonBinding binding;
    binding.input_type=duckdb::LogicalType::INTEGER;binding.consistent=true;binding.volatile_expression=false;binding.can_throw=false;binding.null_intolerant=true;binding.substitution_safe=true;
    // Explicit type facts from the native-binding boundary, not a SQL value evaluator.
    auto eq=std::make_shared<EqualTo>(a,b,binding);JoinSelectionOptions o;
    auto supported=[](const Expression::Ptr&){return true;};auto unsupported=[](const Expression::Ptr&){return false;};
    check(H::can_plan_as_broadcast_hash_join(*join(l,r,JoinHint::NONE,std::make_shared<Inner>(),eq),o,{},supported),"equi auto broadcast eligibility");
    check(!H::can_plan_as_broadcast_hash_join(*join(l,r,right_hint(SHUFFLE_HASH),std::make_shared<Inner>(),eq),o,{},supported),"hinted shuffle blocks source automatic broadcast predicate");
    check(H::can_plan_as_broadcast_hash_join(*join(l,r,right_hint(SHUFFLE_HASH),std::make_shared<Inner>(),eq),o,{},unsupported),"source coarse predicate keeps noShufflePlannedBefore expression, not a global hash support gate");
    rejects([&]{H::can_plan_as_broadcast_hash_join(*join(l,r,JoinHint::NONE,std::make_shared<Inner>(),eq),o,{},{});});
    rejects([&]{H::can_plan_as_broadcast_hash_join(*join(l,r,JoinHint::NONE,std::make_shared<Inner>(),eq),o,{},[](const Expression::Ptr&)->bool{throw std::runtime_error("hash facts unavailable");});});
    auto condition=std::make_shared<Or>(eq,std::make_shared<IsNull>(eq));auto anti=join(l,r,JoinHint::NONE,std::make_shared<LeftAnti>(),condition);
    auto extracted=ExtractSingleColumnNullAwareAntiJoin::unapply(*anti);check(extracted && extracted->first==Expression::Children{a} && extracted->second==Expression::Children{b},"source single-column null-aware anti pattern");
    o.auto_broadcast_join_threshold=-1;
    check(H::can_plan_as_broadcast_hash_join(*anti,o,{},{}),"null-aware anti predicate has its own source path, independent of auto broadcast threshold");
    auto unbound=std::make_shared<EqualTo>(a,b);
    check(!ExtractSingleColumnNullAwareAntiJoin::unapply(*join(l,r,JoinHint::NONE,std::make_shared<LeftAnti>(),std::make_shared<Or>(unbound,std::make_shared<IsNull>(unbound)))),"unbound equality does not bypass semantic determinism proof");
    o.optimize_null_aware_anti_join=false;check(!H::can_plan_as_broadcast_hash_join(*anti,o,{},{}),"null-aware optimization switch independent");
    auto rev=std::make_shared<EqualTo>(b,a,binding);auto reversed=join(l,r,JoinHint::NONE,std::make_shared<LeftAnti>(),std::make_shared<Or>(rev,std::make_shared<IsNull>(rev)));
    check(ExtractSingleColumnNullAwareAntiJoin::unapply(*reversed)->first[0]==a,"null-aware reverse orientation");
    check(!ExtractSingleColumnNullAwareAntiJoin::unapply(*join(l,r,JoinHint::NONE,std::make_shared<Inner>(),condition)),"null-aware only LeftAnti");
    check(!ExtractSingleColumnNullAwareAntiJoin::unapply(*join(l,r,JoinHint::NONE,std::make_shared<LeftAnti>(),std::make_shared<Or>(std::make_shared<IsNull>(eq),eq))),"no invented swapped OR match");
    auto wrong=std::make_shared<EqualTo>(a,a,binding);check(!ExtractSingleColumnNullAwareAntiJoin::unapply(*join(l,r,JoinHint::NONE,std::make_shared<LeftAnti>(),std::make_shared<Or>(eq,std::make_shared<IsNull>(wrong)))) ,"different equality does not match");
}
}
int main(){try{source_hint_matrix();types_and_nested_loop();sizes_thresholds_and_bigints();patterns_and_backend_support();std::cout<<"JoinSelectionHelper fixed-source contracts passed\n";}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
