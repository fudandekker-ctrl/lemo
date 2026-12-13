#include "gtest_runner.hpp"
#include "lemo/execution/joins/hash_join.hpp"
#include "lemo/execution/joins/shuffled_join.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
#include <atomic>
#include <iostream>
#include <thread>
#include "managed_physical_fixture.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace j=e::joins;
using lemo::test::physical::make;using lemo::test::physical::cast;
using Exprs=e::SparkPlan::Expressions;using Attrs=e::SparkPlan::Attributes;
void check(bool b,const char*m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f){try{f();}catch(const std::exception&){return;}throw std::runtime_error("expected invalid hash join");}
auto attr(const char*s,bool nullable=false){return make<c::AttributeReference>(s,duckdb::LogicalType::INTEGER,nullable);}
class Input final : public e::LeafExecNode {
    using Orders = c::SortOrder::Ordering;
    using StoredOrders = c::FieldCodec<Orders>::Stored;
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const c::Attribute>, cppgc::Member<const c::Partitioning>, StoredOrders, int> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, c::AttributePtr attr, c::PartitioningPtr partitioning, Orders ordering = {}) { return {prepare_base(access), {access.member(attr), access.member(partitioning), c::FieldCodec<Orders>::store(access, ordering), 0}}; }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override { ++reads(); return {attribute()}; }
    c::PartitioningPtr output_partitioning() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    Orders output_ordering() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOrders>::read(access, fields_.get<2>()); }
    int &reads() const { return fields_.get<3>(); }
    std::string node_name() const override { return "Input"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children cs) const override { check(cs.empty(), "input leaf"); return make<Input>(attribute(), output_partitioning(), output_ordering()); }
    Ptr copy_with_expressions(Expressions es) const override { check(es.empty(), "input expression fixture"); return copy_with_children({}); }
    bool same_parameters(const e::SparkPlan &p) const override { const auto &other = static_cast<const Input &>(p); return attribute()->fast_equals(*other.attribute()) && *output_partitioning() == *other.output_partitioning(); }
    size_t parameter_hash() const override { return attribute()->hash_code(); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("no native data provider"); }
private:
    c::AttributePtr attribute() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    mutable c::PlanningFields<cppgc::Member<const c::Attribute>, cppgc::Member<const c::Partitioning>, StoredOrders, int> fields_;
};
class Probe final : public j::HashJoin<> {
    using Parent = j::HashJoin<>;
    using StoredKeys = c::FieldCodec<Exprs>::Stored;
    struct GCArgs { GCBase base; std::tuple<StoredKeys, StoredKeys, cppgc::Member<const c::JoinType>, c::QualifiedNative<c::BuildSide>> fields; };
    friend struct c::NodeFactory<Probe>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Ptr l, Ptr r, Exprs lk, Exprs rk, c::JoinType::Ptr type, c::BuildSide side) {
        return {prepare_base(access, l, r), {c::FieldCodec<Exprs>::store(access, lk), c::FieldCodec<Exprs>::store(access, rk), access.member(type), c::qualify_native(side)}};
    }
public:
    Probe(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Parent(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    c::JoinType::Ptr join_type() const override { return c::CurrentAccess::get().local(fields_.get<2>()); }
    std::optional<c::Expression::Ptr> condition() const override { return {}; }
    Exprs left_keys() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredKeys>::read(access, fields_.get<0>()); }
    Exprs right_keys() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredKeys>::read(access, fields_.get<1>()); }
    c::BuildSide build_side() const override { return fields_.get<3>().get(); }
    using Parent::build_plan;using Parent::streamed_plan;using Parent::build_keys;using Parent::streamed_keys;using Parent::build_output;using Parent::streamed_output;
    std::string node_name() const override { return "HashProbe"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { Parent::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return c::collect_expression_arguments(left_keys(), right_keys(), condition()); }
    Ptr copy_with_children(Children cs) const override { return make<Probe>(cs.at(0),cs.at(1),left_keys(),right_keys(),join_type(),build_side()); }
    Ptr copy_with_expressions(Expressions es) const override { c::ExpressionFieldRewriter rw(es);auto l=rw.rewrite(left_keys());auto r=rw.rewrite(right_keys());auto cond=rw.rewrite(condition());rw.require_consumed();check(!cond,"fixture has no condition");return make<Probe>(left(),right(),l,r,join_type(),build_side()); }
    bool same_parameters(const e::SparkPlan &p) const override { const auto &other = static_cast<const Probe &>(p); return *join_type() == *other.join_type() && build_side() == other.build_side() && left_keys() == other.left_keys() && right_keys() == other.right_keys(); }
    size_t parameter_hash() const override { return join_type()->hash_code(); }
    e::PlanningRDD::Ptr do_execute() const override { throw std::logic_error("native hash Task not installed"); }
private:
    c::PlanningFields<StoredKeys, StoredKeys, cppgc::Member<const c::JoinType>, c::QualifiedNative<c::BuildSide>> fields_;
};
// Source ShuffledHashJoinExec explicitly selects ShuffledJoin output and
// partitioning. This fixed FullOuter property fixture tests that linearization,
// without implementing a fake shuffled hash operator or local computation.
class Combined final:public j::HashJoin<j::ShuffledJoin> {
 using Parent=j::HashJoin<j::ShuffledJoin>;
 using StoredKeys = c::FieldCodec<Exprs>::Stored;
 struct GCArgs { GCBase base; std::tuple<StoredKeys, StoredKeys, cppgc::Member<const c::JoinType>> fields; };
 friend struct c::NodeFactory<Combined>;
 static GCArgs prepare(e::PlanningOwnerAccess &access, Ptr l, Ptr r) { return {prepare_base(access,l,r), {c::FieldCodec<Exprs>::store(access,Exprs{l->output()[0]}), c::FieldCodec<Exprs>::store(access,Exprs{r->output()[0]}), access.member(make<c::FullOuter>())}}; }
public:
 Combined(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Parent(access,std::move(args.base)), fields_(std::move(args.fields)) {}
 void Trace(cppgc::Visitor *visitor) const override { Parent::Trace(visitor); fields_.Trace(visitor); }
 c::JoinType::Ptr join_type()const override{return c::CurrentAccess::get().local(fields_.get<2>());}std::optional<c::Expression::Ptr> condition()const override{return {};}
 Exprs left_keys()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredKeys>::read(access,fields_.get<0>());}Exprs right_keys()const override{auto access=c::CurrentAccess::get();return c::FieldRead<StoredKeys>::read(access,fields_.get<1>());}
 c::BuildSide build_side()const override{return c::BuildLeft;}bool is_skew_join()const override{return false;}
 Attributes output()const override{return j::ShuffledJoin::output();}
 c::PartitioningPtr output_partitioning()const override{return j::ShuffledJoin::output_partitioning();}
 c::SortOrder::Ordering output_ordering()const override{return {};}
 using Parent::build_keys;
 std::string arg_string(int32_t)const override{return {};}
 std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
 std::string shuffled_join_node_name()const override{return "CombinedHash";}
 Expressions expression_arguments()const override{return {};}
 Ptr copy_with_children(Children cs)const override{return make<Combined>(cs.at(0),cs.at(1));}
 Ptr copy_with_expressions(Expressions es)const override{check(es.empty(),"fixed combined property fixture");return make<Combined>(left(),right());}
 bool same_parameters(const e::SparkPlan&)const override{return true;}size_t parameter_hash()const override{return 0;}
 e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("no shuffled hash native Task");}
private:c::PlanningFields<StoredKeys,StoredKeys,cppgc::Member<const c::JoinType>> fields_;
};
struct Fixture {
 c::AttributePtr a=attr("a"),b=attr("b",true);
 c::PartitioningPtr lp=make<c::HashPartitioning>(Exprs{a},8),rp=make<c::HashPartitioning>(Exprs{b},8);
 c::SortOrder::Ordering lo{make<c::SortOrder>(a,c::SortDirection::ascending())},ro{make<c::SortOrder>(b,c::SortDirection::descending())};
 e::PlanningBorrow<const Input> l=make<Input>(a,lp,lo),r=make<Input>(b,rp,ro);
 auto hash(c::BuildSide side,c::JoinType::Ptr type=make<c::Inner>()){return make<Probe>(l,r,Exprs{a},Exprs{b},type,side);}
};
class Reads final : public e::PlanningHeapObject {
 struct GCArgs {};
 friend struct c::NodeFactory<Reads>;
 static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
 Reads(e::PlanningOwnerAccess &access,GCArgs &&) noexcept : PlanningHeapObject(access),fields_(std::make_tuple(std::vector<int>{})) {}
 std::vector<int> &value() const { return fields_.get<0>(); }
private: mutable c::PlanningFields<std::vector<int>> fields_;
};
class Flag final : public e::PlanningHeapObject {
 struct GCArgs { bool value; };
 friend struct c::NodeFactory<Flag>;
 static GCArgs prepare(e::PlanningOwnerAccess &,bool value) { return {value}; }
public:
 Flag(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::make_tuple(args.value)) {}
 bool &value() const { return fields_.get<0>(); }
private: mutable c::PlanningFields<bool> fields_;
};
class TypeProbe final : public c::LeafExpression {
 struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<int,c::QualifiedNative<duckdb::LogicalType>,cppgc::Member<const Reads>,cppgc::Member<const Flag>> fields; };
 friend struct c::NodeFactory<TypeProbe>;
 static GCArgs prepare(e::PlanningOwnerAccess &access,int id,duckdb::LogicalType type,e::PlanningBorrow<const Reads> reads,e::PlanningBorrow<const Flag> fail) { return {capture_origin(),prepare_children(access,{}),{id,c::qualify_native(std::move(type)),access.member(reads),access.member(fail)}}; }
public:
 TypeProbe(e::PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
 bool nullable()const override{return false;}
 duckdb::LogicalType data_type()const override{reads()->value().push_back(fields_.get<0>());if(fail()->value())throw std::runtime_error("type getter failure");return fields_.get<1>().get();}
 std::string node_name()const override{return "TypeProbe";}std::string arg_string(int32_t)const override{return {};}
 std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
 void Trace(cppgc::Visitor *visitor)const override{LeafExpression::Trace(visitor);fields_.Trace(visitor);}
protected:
 Ptr copy_with_children(Children)const override{return make<TypeProbe>(fields_.get<0>(),fields_.get<1>().get(),reads(),fail());}
 bool same_parameters(const c::Expression&p)const override{return fields_.get<0>()==static_cast<const TypeProbe&>(p).fields_.get<0>();}size_t parameter_hash()const override{return fields_.get<0>();}
private:
 e::PlanningBorrow<const Reads> reads()const{return c::CurrentAccess::get().local(fields_.get<2>());}
 e::PlanningBorrow<const Flag> fail()const{return c::CurrentAccess::get().local(fields_.get<3>());}
 c::PlanningFields<int,c::QualifiedNative<duckdb::LogicalType>,cppgc::Member<const Reads>,cppgc::Member<const Flag>> fields_;
};
void sides_and_properties(){
 Fixture f;
 for(auto side:{c::BuildLeft,c::BuildRight}){
  auto hash=f.hash(side);check(hash->build_plan()==(side==c::BuildLeft?f.l:f.r) && hash->streamed_plan()==(side==c::BuildLeft?f.r:f.l),"source build/stream plan mapping");
  check(hash->build_keys()==Exprs{side==c::BuildLeft?f.a:f.b} && hash->streamed_keys()==Exprs{side==c::BuildLeft?f.b:f.a},"source key mapping ignores root nullable differences");
  check(hash->build_output()[0]==(side==c::BuildLeft?f.a:f.b) && hash->streamed_output()[0]==(side==c::BuildLeft?f.b:f.a),"source output tuple mapping");
  check(hash->output_partitioning()==(side==c::BuildLeft?f.rp:f.lp) && hash->output_ordering()==(side==c::BuildLeft?f.ro:f.lo),"hash output properties follow streamed side");
  auto out=hash->output();check(out==Attrs({f.a,f.b}),"inner output left-right order independent of build side");
  check(hash->required_child_distribution().size()==2 && bool(cast<c::UnspecifiedDistribution>(hash->required_child_distribution()[0])),"generic hash trait does not impose broadcast/shuffle distribution");
 }
 for(auto type:std::vector<c::JoinType::Ptr>{make<c::LeftOuter>(),make<c::LeftSingle>(),make<c::LeftSemi>(),make<c::LeftAnti>(),make<c::ExistenceJoin>(make<c::AttributeReference>("exists",duckdb::LogicalType::BOOLEAN))}){
  auto right=f.hash(c::BuildRight,type);check(right->output_partitioning()==f.lp && right->output_ordering()==f.lo,"source valid right-built join properties");
  auto wrong=f.hash(c::BuildLeft,type);rejects([&]{wrong->output_partitioning();});rejects([&]{wrong->output_ordering();});
 }
 auto outer=f.hash(c::BuildLeft,make<c::RightOuter>());check(outer->output()[0]->nullable() && outer->output()[0]->expr_id()==f.a->expr_id() && outer->output_partitioning()==f.rp,"right outer null extends left without losing identity");
 auto wrong_right=f.hash(c::BuildRight,make<c::RightOuter>());rejects([&]{wrong_right->output_ordering();});
 auto full=f.hash(c::BuildRight,make<c::FullOuter>());rejects([&]{full->output();});rejects([&]{full->output_partitioning();});
 auto left=f.hash(c::BuildRight,make<c::LeftOuter>());check(left->output()[1]->nullable() && left->output()[0]==f.a,"left outer output preserves left and extends right");
 auto tagged=f.hash(c::BuildRight);c::PlanOperatorIds::get()->set(tagged,8);check(tagged->simple_string_with_node_id()=="HashProbe Inner BuildRight (8)","source build side explain field");c::PlanOperatorIds::get()->clear();
}
void mixin_selection(){
 static_assert(std::is_convertible_v<Combined*,j::BaseJoinExec*>);
 Fixture f;auto combined=make<Combined>(f.l,f.r);
 check(combined->output().size()==2 && combined->output()[0]->nullable() && combined->output()[1]->nullable(),"explicit source ShuffledJoin output wins over HashJoin FullOuter rejection");
 check(bool(cast<c::UnknownPartitioning>(combined->output_partitioning())) && combined->output_partitioning()->num_partitions()==8 && combined->output_ordering().empty(),"source shuffled full outer property choice");
 auto required=combined->required_child_distribution();check(required.size()==2 && bool(cast<c::ClusteredDistribution>(required[0])) && combined->build_keys()[0]==f.a,"one BaseJoinExec preserves shuffled requirements plus hash key lifecycle");
}
void lazy_types_and_failures(){
 Fixture f;auto reads=make<Reads>();auto good=make<Flag>(false),bad=make<Flag>(true);
 auto l1=make<TypeProbe>(1,duckdb::LogicalType::INTEGER,reads,good),l2=make<TypeProbe>(2,duckdb::LogicalType::INTEGER,reads,good),r1=make<TypeProbe>(3,duckdb::LogicalType::INTEGER,reads,good),r2=make<TypeProbe>(4,duckdb::LogicalType::INTEGER,reads,good);
 auto hash=make<Probe>(f.l,f.r,Exprs{l1,l2},Exprs{r1,r2},make<c::Inner>(),c::BuildRight);
 hash->build_plan();hash->build_output();check(reads->value().empty(),"source lazy tuples independent of key typing");hash->build_keys();hash->streamed_keys();check(reads->value()==std::vector<int>({1,2,3,4}),"all left types then all right types, cached on success");
 auto wrong_first=make<TypeProbe>(6,duckdb::LogicalType::VARCHAR,reads,good);reads->value().clear();
 auto eager=make<Probe>(f.l,f.r,Exprs{l1,l2},Exprs{wrong_first,r2},make<c::Inner>(),c::BuildRight);rejects([&]{eager->build_keys();});check(reads->value()==std::vector<int>({1,2,6,4}),"first type mismatch does not bypass source eager type getter order");
 auto failing=make<TypeProbe>(5,duckdb::LogicalType::INTEGER,reads,bad);auto retry=make<Probe>(f.l,f.r,Exprs{failing},Exprs{r1},make<c::Inner>(),c::BuildRight);
 rejects([&]{retry->build_keys();});bad->value()=false;check(retry->build_keys()[0]==r1,"type failure remains retryable like source lazy val");
 auto length=make<Probe>(f.l,f.r,Exprs{l1},Exprs{},make<c::Inner>(),c::BuildRight);const auto before=reads->value().size();rejects([&]{length->build_keys();});check(reads->value().size()==before,"length mismatch rejects before any type getter");
 auto wrong=make<c::AttributeReference>("text",duckdb::LogicalType::VARCHAR);auto types=make<Probe>(f.l,f.r,Exprs{f.a},Exprs{wrong},make<c::Inner>(),c::BuildRight);rejects([&]{types->build_keys();});check(types->output_partitioning()->num_partitions()==8,"type rejection does not change partition plan");
 auto empty=make<Probe>(f.l,f.r,Exprs{},Exprs{},make<c::Inner>(),c::BuildLeft);check(empty->build_keys().empty() && empty->streamed_keys().empty(),"source trait permits equal empty key sequences");
 auto native=duckdb::LogicalType::STRUCT({{"n",duckdb::LogicalType::INTEGER}});auto nonnull=c::TypeAnnotations::struct_type(native,{{"n",duckdb::LogicalType::INTEGER,false,{},{}}});auto nullable=c::TypeAnnotations::struct_type(native,{{"n",duckdb::LogicalType::INTEGER,true,{},{}}});
 auto a=make<c::AttributeReference>("s1",native,false,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},nonnull),b=make<c::AttributeReference>("s2",native,true,c::Metadata{},c::ExprId::new_expr_id(),std::vector<std::string>{},nullable);
 check(make<Probe>(f.l,f.r,Exprs{a},Exprs{b},make<c::Inner>(),c::BuildRight)->build_keys()[0]==b,"native key type equality ignores separate nested null annotations");
 auto renamed_type=duckdb::LogicalType::STRUCT({{"other",duckdb::LogicalType::INTEGER}});auto renamed=make<c::AttributeReference>("renamed",renamed_type);
 auto native_names=make<Probe>(f.l,f.r,Exprs{a},Exprs{renamed},make<c::Inner>(),c::BuildRight);rejects([&]{native_names->build_keys();});
 auto once=f.hash(c::BuildRight);const auto left_reads=f.l->reads(),right_reads=f.r->reads();once->build_output();once->streamed_output();once->build_output();check(f.l->reads()==left_reads+1 && f.r->reads()==right_reads+1,"source output tuple snapshots each child exactly once");
 auto clone=cast<Probe>(once->clone());check(clone && clone->id()!=once->id() && clone->build_side()==c::BuildRight && clone->build_keys()[0]==f.b,"copy gets fresh lazy caches and retains source build side/keys");

}
void concurrent_mapping() {
 e::PlanningHeapHost host;
 auto root=host.export_root([](e::PlanningOwnerAccess &){Fixture f;return f.hash(c::BuildLeft);});
 std::vector<std::thread> threads;
 for(int i=0;i<8;++i)threads.emplace_back([&]{host.invoke([&](e::PlanningOwnerAccess &access){auto plan=access.borrow(root);check(plan->build_keys()[0]==plan->left()->output()[0] && plan->streamed_output()[0]==plan->right()->output()[0],"concurrent lazy mapping stable");});});
 for(auto &thread:threads)thread.join();root.reset();host.collect();host.close();
}

}

TEST(SparkHashJoin, SidesAndProperties) {
    lemo::test::physical::owner_run([] {
        sides_and_properties();
    });
}

TEST(SparkHashJoin, MixinSelection) {
    lemo::test::physical::owner_run([] {
        mixin_selection();
    });
}

TEST(SparkHashJoin, LazyTypesAndFailures) {
    lemo::test::physical::owner_run([] {
        lazy_types_and_failures();
    });
}

TEST(SparkHashJoin, ConcurrentMapping) {
    concurrent_mapping();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
