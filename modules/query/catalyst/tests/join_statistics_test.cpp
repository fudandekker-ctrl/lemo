#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <iostream>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}
template<class Closure,class... Args> auto make_closure(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return Closure::make(access,std::forward<Args>(args)...);
}

using namespace lemo::catalyst;
void check(bool b,const char *m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected missing dependency error");}
class Source final:public LeafNode {
    using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs{PreparedOrigin origin;LeafLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredOutput,StatisticsStored,StoredDistinctKeys,int,int,bool,bool> fields;};friend struct lemo::catalyst::NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes output,Statistics stats,DistinctKeys keys={}){auto origin=capture_origin();auto children=LeafLike<LogicalPlan>::prepare_children(access,{});StoredDistinctKeys stored;for(const auto &key:keys)stored.insert(FieldCodec<ExpressionSet>::store(access,key));return {std::move(origin),std::move(children),{FieldCodec<Attributes>::store(access,std::move(output)),FieldCodec<Statistics>::store(access,std::move(stats)),std::move(stored),0,0,false,false}};}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=CurrentAccess::get();return FieldRead<StoredOutput>::read(access,fields_.get<0>());}
    Statistics compute_stats(const StatisticsOptions &)const override{++fields_.get<3>();if(fields_.get<5>())throw std::runtime_error("stats failed");auto access=CurrentAccess::get();return FieldRead<StatisticsStored>::read(access,fields_.get<1>());}
    DistinctKeys distinct_keys(const DistinctKeyOptions &options)const override{++fields_.get<4>();if(fields_.get<6>())throw std::runtime_error("keys failed");return options.propagate_distinct_keys_enabled?keys():DistinctKeys{};}
    std::string node_name()const override{return "StatisticalSourceFixture";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    int key_reads()const{return fields_.get<4>();}void fail_stats()const{fields_.get<5>()=true;}void fail_keys()const{fields_.get<6>()=true;}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf");auto access=CurrentAccess::get();return NodeFactory<Source>::make(access,output(),FieldRead<StatisticsStored>::read(access,fields_.get<1>()),keys());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf");return copy_with_children({});}
    bool same_parameters(const LogicalPlan &other)const override{return this==&other;}size_t parameter_hash()const override{return 0;}
private:
    DistinctKeys keys()const{auto access=CurrentAccess::get();DistinctKeys result;for(const auto &key:fields_.get<2>())result.insert(FieldRead<ExpressionSetStored>::read(access,key));return result;}
    mutable PlanningFields<StoredOutput,StatisticsStored,StoredDistinctKeys,int,int,bool,bool> fields_;
};
auto attr(const char *name){return make_node<AttributeReference>(name,duckdb::LogicalType::INTEGER);}
NativeComparisonBinding binding(){NativeComparisonBinding b;b.input_type=duckdb::LogicalType::INTEGER;b.consistent=true;b.volatile_expression=false;b.can_throw=false;b.null_intolerant=true;b.substitution_safe=true;return b;}
auto eq(const Expression::Ptr &a,const Expression::Ptr &b){return make_node<EqualTo>(a,b,binding());}
auto source(AttributePtr a,BigInt bytes,DistinctKeys keys={}){return make_node<Source>(LogicalPlan::Attributes{a},Statistics(bytes),keys);}
auto join(const LogicalPlan::Ptr &l,const LogicalPlan::Ptr &r,JoinType::Ptr type,std::optional<Expression::Ptr> condition){return make_node<Join>(l,r,type,condition,JoinHint::NONE);}
DefaultLiteralFactory defaults(){return make_closure<DefaultLiteralFactory>(std::tuple<>{},[](PlanningOwnerAccess &access,const std::tuple<> &,const Expression::Ptr &key)->PlanningBorrow<const Literal>{check(key->data_type()==duckdb::LogicalType::INTEGER,"integer literal fixture");return NodeFactory<Literal>::make(access,duckdb::Value::INTEGER(0));});}

void size_only(){
    auto a=attr("a"),b=attr("b");auto equality=eq(a,b);
    for(auto type:std::vector<JoinType::Ptr>{make_node<Inner>(),make_node<LeftOuter>(),make_node<RightOuter>(),make_node<FullOuter>()}){
        for(bool left_unique:{false,true}){
            auto l=source(a,12,left_unique?DistinctKeys{ExpressionSet({a})}:DistinctKeys{});
            auto r=source(b,20,left_unique?DistinctKeys{}:DistinctKeys{ExpressionSet({b})});
            auto stats=join(l,r,type,equality)->stats({});
            check(stats==Statistics(32),"either unique side gives size-only sum for all four source JoinTypes");
        }
    }
    for(auto sizes:std::vector<std::pair<int,int>>{{0,0},{1,1},{0,1},{1,10},{0,10}}){
        auto l=source(a,sizes.first,{ExpressionSet({a})}),r=source(b,sizes.second);
        const int expected=(sizes.first>1?sizes.first:0)+(sizes.second>1?sizes.second:0);
        check(join(l,r,make_node<Inner>(),equality)->stats({})==Statistics(expected),"unique size branch filters <=1 without clamping zero");
        auto cross=join(l,r,make_node<Cross>(),equality)->stats({});
        check(cross==Statistics((sizes.first>0?sizes.first:1)*(sizes.second>0?sizes.second:1)),"Cross uses positive-size product even with equi keys and uniqueness");
    }
    auto l=source(a,12),r=source(b,20);
    check(join(l,r,make_node<Inner>(),equality)->stats({})==Statistics(240),"no proof retains source product");
    check(join(l,r,make_node<Inner>(),std::nullopt)->stats({})==Statistics(240),"keyless source product");
    BigInt huge=BigInt(1)<<90;
    check(join(source(a,huge),source(b,huge),make_node<Inner>(),equality)->stats({}).size_in_bytes==huge*huge,"default product preserves BigInt");
    StatisticsOptions off;off.distinct_keys.propagate_distinct_keys_enabled=false;
    check(join(source(a,12,{ExpressionSet({a})}),r,make_node<Inner>(),equality)->stats(off)==Statistics(240),"distinct propagation switch retains conservative source estimate");
    for(auto type:std::vector<JoinType::Ptr>{make_node<LeftSemi>(),make_node<LeftAnti>()}){
        ColumnStat col;col.distinct_count=2;col.null_count=1;
        Statistics complete(42,3,AttributeMap<ColumnStat>({{a,col}}),true);
        auto left=make_node<Source>(LogicalPlan::Attributes{a},complete,DistinctKeys{ExpressionSet({a})});
        auto right=source(b,20);right->fail_stats();right->fail_keys();
        auto p=join(left,right,type,equality);
        check(p->stats({})==complete,"semi/anti preserve all left statistical fields without right access");
        check(p->distinct_keys({})==DistinctKeys{ExpressionSet({a})},"semi/anti preserve left keys without right access");
    }
    auto right_bad_keys=source(b,20);right_bad_keys->fail_keys();
    check(join(source(a,12,{ExpressionSet({a})}),right_bad_keys,make_node<Inner>(),equality)->stats({})==Statistics(32),"left uniqueness skips right distinct proof");
    check(right_bad_keys->key_reads()==0,"source unique-side OR short-circuits");
    Statistics rich(12,7,{},true);
    auto rich_left=make_node<Source>(LogicalPlan::Attributes{a},rich,DistinctKeys{ExpressionSet({a})});
    check(join(rich_left,source(b,20),make_node<Inner>(),equality)->stats({})==Statistics(32),"unique sum creates size-only result, dropping row/runtime fields");
    StatisticsOptions cbo;cbo.cbo_enabled=true;
    check(join(l,r,make_node<Inner>(),equality)->stats(cbo)==Statistics(240),"unknown child rows use the original size-only Join fallback");
}
void distinct_propagation(){
    auto a=attr("a"),a2=attr("a2"),b=attr("b"),b2=attr("b2");
    Expression::Ptr condition=make_node<And>(eq(a,b),eq(a2,b2));
    auto l=make_node<Source>(LogicalPlan::Attributes{a,a2},Statistics(10),DistinctKeys{ExpressionSet({a})});
    auto r=make_node<Source>(LogicalPlan::Attributes{b,b2},Statistics(20),DistinctKeys{ExpressionSet({b})});
    check(join(l,r,make_node<Inner>(),condition)->distinct_keys({})==DistinctKeys{ExpressionSet({a}),ExpressionSet({b})},"Inner both strict subsets unique preserves both proofs");
    check(join(l,r,make_node<LeftOuter>(),condition)->distinct_keys({})==DistinctKeys{ExpressionSet({a})},"LeftOuter keeps only left");
    check(join(l,r,make_node<RightOuter>(),condition)->distinct_keys({})==DistinctKeys{ExpressionSet({b})},"RightOuter keeps only right");
    check(join(l,r,make_node<FullOuter>(),condition)->distinct_keys({}).empty(),"FullOuter cannot propagate uniqueness");
    check(join(l,r,make_node<Cross>(),condition)->distinct_keys({}).empty(),"Cross does not use Inner proof branch");
    auto left_composite=make_node<Source>(LogicalPlan::Attributes{a,a2},Statistics(10),DistinctKeys{ExpressionSet({a,a2})});
    auto right_composite=make_node<Source>(LogicalPlan::Attributes{b,b2},Statistics(20),DistinctKeys{ExpressionSet({b,b2})});
    check(join(left_composite,right_composite,make_node<Inner>(),eq(a,b))->distinct_keys({}).empty(),"subset direction rejects missing composite keys");
    check(join(left_composite,r,make_node<Inner>(),eq(a,b))->distinct_keys({})==DistinctKeys{ExpressionSet({a,a2})},"only right unique preserves left composite proof even if left join key is not unique");
    check(join(l,right_composite,make_node<Inner>(),eq(a,b))->distinct_keys({})==DistinctKeys{ExpressionSet({b,b2})},"only left unique preserves right composite proof");
    auto actual_left=make_node<Distinct>(source(a,10)),actual_right=make_node<Distinct>(source(b,20));
    auto first=join(actual_left,actual_right,make_node<Inner>(),eq(a,b));
    auto c=attr("c");auto third=make_node<Distinct>(source(c,30));
    check(join(first,third,make_node<Inner>(),eq(a,c))->stats({})==Statistics(60),"nested actual Distinct -> Join proof -> size visitor composes recursively");
    DistinctKeyOptions disabled;disabled.propagate_distinct_keys_enabled=false;
    check(join(actual_left,actual_right,make_node<Inner>(),eq(a,b))->distinct_keys(disabled).empty(),"Join lazy trait obeys propagation off");
}
class CanonicalTrap final:public UnaryExpression {
    struct GCArgs{PreparedOrigin origin;UnaryLike<Expression>::PreparedChildren children;std::tuple<std::string,int> fields;};friend struct lemo::catalyst::NodeFactory<CanonicalTrap>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr child,std::string message){Children raw{std::move(child)};auto origin=capture_origin();return {std::move(origin),UnaryLike<Expression>::prepare_children(access,std::move(raw)),{std::move(message),0}};}
public:
    CanonicalTrap(PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{UnaryExpression::Trace(v);fields_.Trace(v);}
    duckdb::LogicalType data_type()const override{return child()->data_type();}
    bool nullable()const override{return child()->nullable();}
    std::string node_name()const override{return "CanonicalTrap";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    int canonical_calls()const{return fields_.get<1>();}
protected:
    Ptr compute_canonicalized()const override{++fields_.get<1>();throw std::runtime_error(message());}
    Ptr copy_with_children(Children children)const override{return make_node<CanonicalTrap>(children.at(0),message());}
    bool same_parameters(const Expression &other)const override{return message()==static_cast<const CanonicalTrap &>(other).message();}
    size_t parameter_hash()const override{return std::hash<std::string>{}(message());}
private:const std::string &message()const{return fields_.get<0>();}
    mutable PlanningFields<std::string,int> fields_;
};
void source_evaluation_order(){
    auto a=attr("a"),b=attr("b");auto trap=make_node<CanonicalTrap>(a,"left canonical trap");
    auto l=source(a,10),r=source(b,20);
    check(join(l,r,make_node<Inner>(),eq(trap,b))->stats({})==Statistics(200),"no distinct candidates avoid all key canonicalization");
    check(trap->canonical_calls()==0,"source exists constructs key set only inside visited candidate");
    rejects([&]{join(source(a,10,{ExpressionSet({a})}),r,make_node<Inner>(),eq(trap,b))->stats({});},"left canonical trap");
    auto right_trap=make_node<CanonicalTrap>(b,"right canonical trap");
    const auto calls=trap->canonical_calls();
    rejects([&]{join(source(a,10,{ExpressionSet({a})}),r,make_node<Inner>(),eq(trap,right_trap))->distinct_keys({});},"right canonical trap");
    check(trap->canonical_calls()==calls,"distinct visitor constructs right key set before left");
}
void null_safe_and_failures(){
    auto a=attr("a"),b=attr("b");auto l=source(a,10,{ExpressionSet({a})}),r=source(b,20,{ExpressionSet({b})});
    auto condition=make_node<EqualNullSafe>(a,b,binding());auto p=join(l,r,make_node<Inner>(),condition);
    rejects([&]{p->stats({});},"native default Literal factory is required");
    StatisticsOptions options;options.distinct_keys.default_literal=defaults();
    check(p->stats(options)==Statistics(200),"NULL-safe extracted Coalesce/IsNull keys do not contain bare attribute unique proof");
    check(p->distinct_keys(options.distinct_keys).empty(),"NULL-safe keys do not invent mathematically equivalent proofs");
    auto extracted=ExtractEquiJoinKeys::unapply(*p,options.distinct_keys.default_literal);
    auto qualified_l=source(a,10,{ExpressionSet(extracted->left_keys)}),qualified_r=source(b,20,{ExpressionSet(extracted->right_keys)});
    auto qualified=join(qualified_l,qualified_r,make_node<Inner>(),condition);
    check(qualified->stats(options)==Statistics(30),"exact extracted-key uniqueness can support NULL-safe sum");
    check(qualified->distinct_keys(options.distinct_keys).size()==2,"exact NULL-safe proofs propagated");
    auto bad=source(a,10);bad->fail_keys();
    rejects([&]{join(bad,r,make_node<Inner>(),eq(a,b))->stats({});},"keys failed");
    auto bad_stats=source(b,20);bad_stats->fail_stats();
    rejects([&]{join(l,bad_stats,make_node<Inner>(),eq(a,b))->stats({});},"stats failed");
}
}

TEST(CatalystJoinStatistics, SizeOnly) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { size_only(); });
}

TEST(CatalystJoinStatistics, DistinctPropagation) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { distinct_propagation(); });
}

TEST(CatalystJoinStatistics, SourceEvaluationOrder) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { source_evaluation_order(); });
}

TEST(CatalystJoinStatistics, NullSafeAndFailures) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { null_safe_and_failures(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
