#include "cspark/execution/joins/hash_join.hpp"
#include "cspark/execution/joins/shuffled_join.hpp"
#include "cspark/catalyst/plans/expression_fields.hpp"
#include <atomic>
#include <iostream>
#include <thread>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace j=e::joins;
using Exprs=e::SparkPlan::Expressions;using Attrs=e::SparkPlan::Attributes;
void check(bool b,const char*m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected invalid hash join");}
auto attr(const char*s,bool nullable=false){return std::make_shared<c::AttributeReference>(s,duckdb::LogicalType::INTEGER,nullable);}
class Input final:public e::LeafExecNode {
public:
 Input(c::AttributePtr a,c::PartitioningPtr p,c::SortOrder::Ordering o={}):a_(a),p_(p),o_(o){}
 Attributes output()const override{++reads;return {a_};}c::PartitioningPtr output_partitioning()const override{return p_;}c::SortOrder::Ordering output_ordering()const override{return o_;}
 std::string node_name()const override{return "Input";}std::string arg_string(size_t)const override{return {};}
 std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
 mutable std::atomic<int> reads{0};
protected:
 Expressions expression_arguments()const override{return {};}
 Ptr copy_with_children(Children cs)const override{check(cs.empty(),"input leaf");return std::make_shared<Input>(a_,p_,o_);}
 Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"input expression fixture");return copy_with_children({});}
 bool same_parameters(const e::SparkPlan&p)const override{const auto&other=static_cast<const Input&>(p);return a_->fast_equals(*other.a_) && *p_==*other.p_;}
 size_t parameter_hash()const override{return a_->hash_code();}
 BatchRDDPtr do_execute()const override{throw std::logic_error("no native data provider");}
private:c::AttributePtr a_;c::PartitioningPtr p_;c::SortOrder::Ordering o_;
};
class Probe final:public j::HashJoin<> {
public:
 Probe(Ptr l,Ptr r,Exprs lk,Exprs rk,c::JoinType::Ptr type,c::BuildSide side):HashJoin(l,r),lk_(lk),rk_(rk),type_(type),side_(side){}
 const c::JoinType::Ptr&join_type()const override{return type_;}const std::optional<c::Expression::Ptr>&condition()const override{return condition_;}
 const Exprs&left_keys()const override{return lk_;}const Exprs&right_keys()const override{return rk_;}c::BuildSide build_side()const override{return side_;}
 using HashJoin::build_plan;using HashJoin::streamed_plan;using HashJoin::build_keys;using HashJoin::streamed_keys;using HashJoin::build_output;using HashJoin::streamed_output;
 std::string node_name()const override{return "HashProbe";}std::string arg_string(size_t)const override{return {};}
 std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
 Expressions expression_arguments()const override{return c::collect_expression_arguments(lk_,rk_,condition_);}
 Ptr copy_with_children(Children cs)const override{return std::make_shared<Probe>(cs.at(0),cs.at(1),lk_,rk_,type_,side_);}
 Ptr copy_with_expressions(Expressions es)const override{c::ExpressionFieldRewriter rw(es);auto l=rw.rewrite(lk_);auto r=rw.rewrite(rk_);auto cond=rw.rewrite(condition_);rw.require_consumed();check(!cond,"fixture has no condition");return std::make_shared<Probe>(left(),right(),l,r,type_,side_);}
 bool same_parameters(const e::SparkPlan&p)const override{const auto&other=static_cast<const Probe&>(p);return type_->operator==(*other.type_) && side_==other.side_ && lk_==other.lk_ && rk_==other.rk_;}
 size_t parameter_hash()const override{return type_->hash_code();}
 BatchRDDPtr do_execute()const override{throw std::logic_error("native hash Task not installed");}
private:const Exprs lk_,rk_;const c::JoinType::Ptr type_;const c::BuildSide side_;const std::optional<c::Expression::Ptr>condition_;
};
// Source ShuffledHashJoinExec explicitly selects ShuffledJoin output and
// partitioning. This fixed FullOuter property fixture tests that linearization,
// without implementing a fake shuffled hash operator or local computation.
class Combined final:public j::HashJoin<j::ShuffledJoin> {
 using Parent=j::HashJoin<j::ShuffledJoin>;
public:
 Combined(Ptr l,Ptr r):Parent(l,r),lk_{l->output()[0]},rk_{r->output()[0]}{}
 const c::JoinType::Ptr&join_type()const override{return type_;}const std::optional<c::Expression::Ptr>&condition()const override{return condition_;}
 const Exprs&left_keys()const override{return lk_;}const Exprs&right_keys()const override{return rk_;}
 c::BuildSide build_side()const override{return c::BuildLeft;}bool is_skew_join()const override{return false;}
 Attributes output()const override{return j::ShuffledJoin::output();}
 c::PartitioningPtr output_partitioning()const override{return j::ShuffledJoin::output_partitioning();}
 c::SortOrder::Ordering output_ordering()const override{return {};}
 using Parent::build_keys;
 std::string arg_string(size_t)const override{return {};}
 std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
 std::string shuffled_join_node_name()const override{return "CombinedHash";}
 Expressions expression_arguments()const override{return {};}
 Ptr copy_with_children(Children cs)const override{return std::make_shared<Combined>(cs.at(0),cs.at(1));}
 Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"fixed combined property fixture");return std::make_shared<Combined>(left(),right());}
 bool same_parameters(const e::SparkPlan&)const override{return true;}size_t parameter_hash()const override{return 0;}
 BatchRDDPtr do_execute()const override{throw std::logic_error("no shuffled hash native Task");}
private:const Exprs lk_,rk_;const c::JoinType::Ptr type_=std::make_shared<c::FullOuter>();const std::optional<c::Expression::Ptr>condition_;
};
struct Fixture {
 c::AttributePtr a=attr("a"),b=attr("b",true);
 c::PartitioningPtr lp=std::make_shared<c::HashPartitioning>(Exprs{a},8),rp=std::make_shared<c::HashPartitioning>(Exprs{b},8);
 c::SortOrder::Ordering lo{std::make_shared<c::SortOrder>(a,c::SortDirection::ascending())},ro{std::make_shared<c::SortOrder>(b,c::SortDirection::descending())};
 std::shared_ptr<Input> l=std::make_shared<Input>(a,lp,lo),r=std::make_shared<Input>(b,rp,ro);
 auto hash(c::BuildSide side,c::JoinType::Ptr type=std::make_shared<c::Inner>()){return std::make_shared<Probe>(l,r,Exprs{a},Exprs{b},type,side);}
};
class TypeProbe final:public c::LeafExpression {
public:
 TypeProbe(int id,duckdb::LogicalType type,std::shared_ptr<std::vector<int>> reads,std::shared_ptr<bool>fail):id_(id),type_(type),reads_(reads),fail_(fail){}
 bool nullable()const override{return false;}
 duckdb::LogicalType data_type()const override{reads_->push_back(id_);if(*fail_)throw std::runtime_error("type getter failure");return type_;}
 std::string node_name()const override{return "TypeProbe";}std::string arg_string(size_t)const override{return {};}
 std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
 Ptr copy_with_children(Children)const override{return std::make_shared<TypeProbe>(id_,type_,reads_,fail_);}
 bool same_parameters(const c::Expression&p)const override{return id_==static_cast<const TypeProbe&>(p).id_;}size_t parameter_hash()const override{return id_;}
private:int id_;duckdb::LogicalType type_;std::shared_ptr<std::vector<int>>reads_;std::shared_ptr<bool>fail_;
};
void sides_and_properties(){
 Fixture f;
 for(auto side:{c::BuildLeft,c::BuildRight}){
  auto hash=f.hash(side);check(hash->build_plan()==(side==c::BuildLeft?f.l:f.r) && hash->streamed_plan()==(side==c::BuildLeft?f.r:f.l),"source build/stream plan mapping");
  check(hash->build_keys()==Exprs{side==c::BuildLeft?f.a:f.b} && hash->streamed_keys()==Exprs{side==c::BuildLeft?f.b:f.a},"source key mapping ignores root nullable differences");
  check(hash->build_output()[0]==(side==c::BuildLeft?f.a:f.b) && hash->streamed_output()[0]==(side==c::BuildLeft?f.b:f.a),"source output tuple mapping");
  check(hash->output_partitioning()==(side==c::BuildLeft?f.rp:f.lp) && hash->output_ordering()==(side==c::BuildLeft?f.ro:f.lo),"hash output properties follow streamed side");
  auto out=hash->output();check(out==Attrs({f.a,f.b}),"inner output left-right order independent of build side");
  check(hash->required_child_distribution().size()==2 && dynamic_cast<const c::UnspecifiedDistribution*>(hash->required_child_distribution()[0].get()),"generic hash trait does not impose broadcast/shuffle distribution");
 }
 for(auto type:std::vector<c::JoinType::Ptr>{std::make_shared<c::LeftOuter>(),std::make_shared<c::LeftSingle>(),std::make_shared<c::LeftSemi>(),std::make_shared<c::LeftAnti>(),std::make_shared<c::ExistenceJoin>(std::make_shared<c::AttributeReference>("exists",duckdb::LogicalType::BOOLEAN))}){
  auto right=f.hash(c::BuildRight,type);check(right->output_partitioning()==f.lp && right->output_ordering()==f.lo,"source valid right-built join properties");
  auto wrong=f.hash(c::BuildLeft,type);rejects([&]{wrong->output_partitioning();});rejects([&]{wrong->output_ordering();});
 }
 auto outer=f.hash(c::BuildLeft,std::make_shared<c::RightOuter>());check(outer->output()[0]->nullable() && outer->output()[0]->expr_id()==f.a->expr_id() && outer->output_partitioning()==f.rp,"right outer null extends left without losing identity");
 auto wrong_right=f.hash(c::BuildRight,std::make_shared<c::RightOuter>());rejects([&]{wrong_right->output_ordering();});
 auto full=f.hash(c::BuildRight,std::make_shared<c::FullOuter>());rejects([&]{full->output();});rejects([&]{full->output_partitioning();});
 auto left=f.hash(c::BuildRight,std::make_shared<c::LeftOuter>());check(left->output()[1]->nullable() && left->output()[0]==f.a,"left outer output preserves left and extends right");
 auto tagged=f.hash(c::BuildRight);c::PlanOperatorIds::get()[tagged]=8;check(tagged->simple_string_with_node_id()=="HashProbe Inner BuildRight (8)","source build side explain field");c::PlanOperatorIds::get().clear();
}
void mixin_selection(){
 static_assert(std::is_convertible_v<Combined*,j::BaseJoinExec*>);
 Fixture f;auto combined=std::make_shared<Combined>(f.l,f.r);
 check(combined->output().size()==2 && combined->output()[0]->nullable() && combined->output()[1]->nullable(),"explicit source ShuffledJoin output wins over HashJoin FullOuter rejection");
 check(dynamic_cast<const c::UnknownPartitioning*>(combined->output_partitioning().get()) && combined->output_partitioning()->num_partitions()==8 && combined->output_ordering().empty(),"source shuffled full outer property choice");
 auto required=combined->required_child_distribution();check(required.size()==2 && dynamic_cast<const c::ClusteredDistribution*>(required[0].get()) && combined->build_keys()[0]==f.a,"one BaseJoinExec preserves shuffled requirements plus hash key lifecycle");
}
void lazy_types_and_failures(){
 Fixture f;auto reads=std::make_shared<std::vector<int>>();auto good=std::make_shared<bool>(false),bad=std::make_shared<bool>(true);
 auto l1=std::make_shared<TypeProbe>(1,duckdb::LogicalType::INTEGER,reads,good),l2=std::make_shared<TypeProbe>(2,duckdb::LogicalType::INTEGER,reads,good),r1=std::make_shared<TypeProbe>(3,duckdb::LogicalType::INTEGER,reads,good),r2=std::make_shared<TypeProbe>(4,duckdb::LogicalType::INTEGER,reads,good);
 auto hash=std::make_shared<Probe>(f.l,f.r,Exprs{l1,l2},Exprs{r1,r2},std::make_shared<c::Inner>(),c::BuildRight);
 hash->build_plan();hash->build_output();check(reads->empty(),"source lazy tuples independent of key typing");hash->build_keys();hash->streamed_keys();check(*reads==std::vector<int>({1,2,3,4}),"all left types then all right types, cached on success");
 auto wrong_first=std::make_shared<TypeProbe>(6,duckdb::LogicalType::VARCHAR,reads,good);reads->clear();
 auto eager=std::make_shared<Probe>(f.l,f.r,Exprs{l1,l2},Exprs{wrong_first,r2},std::make_shared<c::Inner>(),c::BuildRight);rejects([&]{eager->build_keys();});check(*reads==std::vector<int>({1,2,6,4}),"first type mismatch does not bypass source eager type getter order");
 auto failing=std::make_shared<TypeProbe>(5,duckdb::LogicalType::INTEGER,reads,bad);auto retry=std::make_shared<Probe>(f.l,f.r,Exprs{failing},Exprs{r1},std::make_shared<c::Inner>(),c::BuildRight);
 rejects([&]{retry->build_keys();});*bad=false;check(retry->build_keys()[0]==r1,"type failure remains retryable like source lazy val");
 auto length=std::make_shared<Probe>(f.l,f.r,Exprs{l1},Exprs{},std::make_shared<c::Inner>(),c::BuildRight);const auto before=reads->size();rejects([&]{length->build_keys();});check(reads->size()==before,"length mismatch rejects before any type getter");
 auto wrong=std::make_shared<c::AttributeReference>("text",duckdb::LogicalType::VARCHAR);auto types=std::make_shared<Probe>(f.l,f.r,Exprs{f.a},Exprs{wrong},std::make_shared<c::Inner>(),c::BuildRight);rejects([&]{types->build_keys();});check(types->output_partitioning()->num_partitions()==8,"type rejection does not change partition plan");
 auto empty=std::make_shared<Probe>(f.l,f.r,Exprs{},Exprs{},std::make_shared<c::Inner>(),c::BuildLeft);check(empty->build_keys().empty() && empty->streamed_keys().empty(),"source trait permits equal empty key sequences");
 auto native=duckdb::LogicalType::STRUCT({{"n",duckdb::LogicalType::INTEGER}});auto nonnull=c::TypeAnnotations::struct_type(native,{{"n",duckdb::LogicalType::INTEGER,false,{},{}}});auto nullable=c::TypeAnnotations::struct_type(native,{{"n",duckdb::LogicalType::INTEGER,true,{},{}}});
 auto a=std::make_shared<c::AttributeReference>("s1",native,false,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},nonnull),b=std::make_shared<c::AttributeReference>("s2",native,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},nullable);
 check(std::make_shared<Probe>(f.l,f.r,Exprs{a},Exprs{b},std::make_shared<c::Inner>(),c::BuildRight)->build_keys()[0]==b,"native key type equality ignores separate nested null annotations");
 auto renamed_type=duckdb::LogicalType::STRUCT({{"other",duckdb::LogicalType::INTEGER}});auto renamed=std::make_shared<c::AttributeReference>("renamed",renamed_type);
 auto native_names=std::make_shared<Probe>(f.l,f.r,Exprs{a},Exprs{renamed},std::make_shared<c::Inner>(),c::BuildRight);rejects([&]{native_names->build_keys();});
 auto once=f.hash(c::BuildRight);const auto left_reads=f.l->reads.load(),right_reads=f.r->reads.load();once->build_output();once->streamed_output();once->build_output();check(f.l->reads==left_reads+1 && f.r->reads==right_reads+1,"source output tuple snapshots each child exactly once");
 auto clone=std::dynamic_pointer_cast<const Probe>(once->clone());check(clone && clone->id()!=once->id() && clone->build_side()==c::BuildRight && clone->build_keys()[0]==f.b,"copy gets fresh lazy caches and retains source build side/keys");
 auto concurrent=f.hash(c::BuildLeft);std::vector<std::thread>threads;for(int i=0;i<8;++i)threads.emplace_back([&]{check(concurrent->build_keys()[0]==f.a && concurrent->streamed_output()[0]==f.b,"concurrent lazy mapping stable");});for(auto&t:threads)t.join();
}
}
int main(){try{sides_and_properties();mixin_selection();lazy_types_and_failures();std::cout<<"HashJoin planning contracts passed\n";}catch(const std::exception&e){std::cerr<<e.what()<<'\n';return 1;}}
