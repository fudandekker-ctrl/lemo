#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool b,const char *m){if(!b)throw std::runtime_error(m);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected missing dependency error");}
class Source final:public LeafNode {
public:
    Source(Attributes output,Statistics stats,DistinctKeys keys={}):output_(std::move(output)),statistics_(std::move(stats)),keys_(std::move(keys)){}
    Attributes output()const override{return output_;}
    Statistics compute_stats(const StatisticsOptions &)const override{++stats_reads;if(fail_stats)throw std::runtime_error("stats failed");return statistics_;}
    DistinctKeys distinct_keys(const DistinctKeyOptions &options)const override{++key_reads;if(fail_keys)throw std::runtime_error("keys failed");return options.propagate_distinct_keys_enabled?keys_:DistinctKeys{};}
    std::string node_name()const override{return "StatisticalSourceFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    mutable int stats_reads=0,key_reads=0;bool fail_stats=false,fail_keys=false;
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf");return std::make_shared<Source>(output_,statistics_,keys_);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf");return copy_with_children({});}
    bool same_parameters(const LogicalPlan &other)const override{return this==&other;}
    size_t parameter_hash()const override{return 0;}
private:Attributes output_;Statistics statistics_;DistinctKeys keys_;
};
auto attr(const char *name){return std::make_shared<AttributeReference>(name,duckdb::LogicalType::INTEGER);}
NativeComparisonBinding binding(){NativeComparisonBinding b;b.input_type=duckdb::LogicalType::INTEGER;b.consistent=true;b.volatile_expression=false;b.can_throw=false;b.null_intolerant=true;b.substitution_safe=true;return b;}
auto eq(const Expression::Ptr &a,const Expression::Ptr &b){return std::make_shared<EqualTo>(a,b,binding());}
auto source(AttributePtr a,BigInt bytes,DistinctKeys keys={}){return std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(bytes),keys);}
auto join(const LogicalPlan::Ptr &l,const LogicalPlan::Ptr &r,JoinType::Ptr type,std::optional<Expression::Ptr> condition){return std::make_shared<Join>(l,r,type,condition,JoinHint::NONE);}
auto defaults=[](const Expression::Ptr &key){check(key->data_type()==duckdb::LogicalType::INTEGER,"integer literal fixture");return std::make_shared<const Literal>(duckdb::Value::INTEGER(0));};
void size_only(){
    auto a=attr("a"),b=attr("b");auto equality=eq(a,b);
    for(auto type:std::vector<JoinType::Ptr>{std::make_shared<Inner>(),std::make_shared<LeftOuter>(),std::make_shared<RightOuter>(),std::make_shared<FullOuter>()}){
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
        check(join(l,r,std::make_shared<Inner>(),equality)->stats({})==Statistics(expected),"unique size branch filters <=1 without clamping zero");
        auto cross=join(l,r,std::make_shared<Cross>(),equality)->stats({});
        check(cross==Statistics((sizes.first>0?sizes.first:1)*(sizes.second>0?sizes.second:1)),"Cross uses positive-size product even with equi keys and uniqueness");
    }
    auto l=source(a,12),r=source(b,20);
    check(join(l,r,std::make_shared<Inner>(),equality)->stats({})==Statistics(240),"no proof retains source product");
    check(join(l,r,std::make_shared<Inner>(),std::nullopt)->stats({})==Statistics(240),"keyless source product");
    BigInt huge=BigInt(1)<<90;
    check(join(source(a,huge),source(b,huge),std::make_shared<Inner>(),equality)->stats({}).size_in_bytes==huge*huge,"default product preserves BigInt");
    StatisticsOptions off;off.distinct_keys.propagate_distinct_keys_enabled=false;
    check(join(source(a,12,{ExpressionSet({a})}),r,std::make_shared<Inner>(),equality)->stats(off)==Statistics(240),"distinct propagation switch retains conservative source estimate");
    for(auto type:std::vector<JoinType::Ptr>{std::make_shared<LeftSemi>(),std::make_shared<LeftAnti>()}){
        ColumnStat col;col.distinct_count=2;col.null_count=1;
        Statistics complete(42,3,AttributeMap<ColumnStat>({{a,col}}),true);
        auto left=std::make_shared<Source>(LogicalPlan::Attributes{a},complete,DistinctKeys{ExpressionSet({a})});
        auto right=source(b,20);right->fail_stats=true;right->fail_keys=true;
        auto p=join(left,right,type,equality);
        check(p->stats({})==complete,"semi/anti preserve all left statistical fields without right access");
        check(p->distinct_keys({})==DistinctKeys{ExpressionSet({a})},"semi/anti preserve left keys without right access");
    }
    auto right_bad_keys=source(b,20);right_bad_keys->fail_keys=true;
    check(join(source(a,12,{ExpressionSet({a})}),right_bad_keys,std::make_shared<Inner>(),equality)->stats({})==Statistics(32),"left uniqueness skips right distinct proof");
    check(right_bad_keys->key_reads==0,"source unique-side OR short-circuits");
    Statistics rich(12,7,{},true);
    auto rich_left=std::make_shared<Source>(LogicalPlan::Attributes{a},rich,DistinctKeys{ExpressionSet({a})});
    check(join(rich_left,source(b,20),std::make_shared<Inner>(),equality)->stats({})==Statistics(32),"unique sum creates size-only result, dropping row/runtime fields");
    StatisticsOptions cbo;cbo.cbo_enabled=true;
    check(join(l,r,std::make_shared<Inner>(),equality)->stats(cbo)==Statistics(240),"unknown child rows use the original size-only Join fallback");
}
void distinct_propagation(){
    auto a=attr("a"),a2=attr("a2"),b=attr("b"),b2=attr("b2");
    Expression::Ptr condition=std::make_shared<And>(eq(a,b),eq(a2,b2));
    auto l=std::make_shared<Source>(LogicalPlan::Attributes{a,a2},Statistics(10),DistinctKeys{ExpressionSet({a})});
    auto r=std::make_shared<Source>(LogicalPlan::Attributes{b,b2},Statistics(20),DistinctKeys{ExpressionSet({b})});
    check(join(l,r,std::make_shared<Inner>(),condition)->distinct_keys({})==DistinctKeys{ExpressionSet({a}),ExpressionSet({b})},"Inner both strict subsets unique preserves both proofs");
    check(join(l,r,std::make_shared<LeftOuter>(),condition)->distinct_keys({})==DistinctKeys{ExpressionSet({a})},"LeftOuter keeps only left");
    check(join(l,r,std::make_shared<RightOuter>(),condition)->distinct_keys({})==DistinctKeys{ExpressionSet({b})},"RightOuter keeps only right");
    check(join(l,r,std::make_shared<FullOuter>(),condition)->distinct_keys({}).empty(),"FullOuter cannot propagate uniqueness");
    check(join(l,r,std::make_shared<Cross>(),condition)->distinct_keys({}).empty(),"Cross does not use Inner proof branch");
    auto left_composite=std::make_shared<Source>(LogicalPlan::Attributes{a,a2},Statistics(10),DistinctKeys{ExpressionSet({a,a2})});
    auto right_composite=std::make_shared<Source>(LogicalPlan::Attributes{b,b2},Statistics(20),DistinctKeys{ExpressionSet({b,b2})});
    check(join(left_composite,right_composite,std::make_shared<Inner>(),eq(a,b))->distinct_keys({}).empty(),"subset direction rejects missing composite keys");
    check(join(left_composite,r,std::make_shared<Inner>(),eq(a,b))->distinct_keys({})==DistinctKeys{ExpressionSet({a,a2})},"only right unique preserves left composite proof even if left join key is not unique");
    check(join(l,right_composite,std::make_shared<Inner>(),eq(a,b))->distinct_keys({})==DistinctKeys{ExpressionSet({b,b2})},"only left unique preserves right composite proof");
    auto actual_left=std::make_shared<Distinct>(source(a,10)),actual_right=std::make_shared<Distinct>(source(b,20));
    auto first=join(actual_left,actual_right,std::make_shared<Inner>(),eq(a,b));
    auto c=attr("c");auto third=std::make_shared<Distinct>(source(c,30));
    check(join(first,third,std::make_shared<Inner>(),eq(a,c))->stats({})==Statistics(60),"nested actual Distinct -> Join proof -> size visitor composes recursively");
    DistinctKeyOptions disabled;disabled.propagate_distinct_keys_enabled=false;
    check(join(actual_left,actual_right,std::make_shared<Inner>(),eq(a,b))->distinct_keys(disabled).empty(),"Join lazy trait obeys propagation off");
}
class CanonicalTrap final:public UnaryExpression {
public:
    CanonicalTrap(Ptr child,std::string message):UnaryExpression(std::move(child)),message_(std::move(message)){}
    duckdb::LogicalType data_type()const override{return child()->data_type();}
    bool nullable()const override{return child()->nullable();}
    std::string node_name()const override{return "CanonicalTrap";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    mutable int canonical_calls=0;
protected:
    Ptr compute_canonicalized()const override{++canonical_calls;throw std::runtime_error(message_);}
    Ptr copy_with_children(Children children)const override{return std::make_shared<CanonicalTrap>(children.at(0),message_);}
    bool same_parameters(const Expression &other)const override{return message_==static_cast<const CanonicalTrap &>(other).message_;}
    size_t parameter_hash()const override{return std::hash<std::string>{}(message_);}
private:std::string message_;
};
void source_evaluation_order(){
    auto a=attr("a"),b=attr("b");auto trap=std::make_shared<CanonicalTrap>(a,"left canonical trap");
    auto l=source(a,10),r=source(b,20);
    check(join(l,r,std::make_shared<Inner>(),eq(trap,b))->stats({})==Statistics(200),"no distinct candidates avoid all key canonicalization");
    check(trap->canonical_calls==0,"source exists constructs key set only inside visited candidate");
    rejects([&]{join(source(a,10,{ExpressionSet({a})}),r,std::make_shared<Inner>(),eq(trap,b))->stats({});},"left canonical trap");
    auto right_trap=std::make_shared<CanonicalTrap>(b,"right canonical trap");
    const auto calls=trap->canonical_calls;
    rejects([&]{join(source(a,10,{ExpressionSet({a})}),r,std::make_shared<Inner>(),eq(trap,right_trap))->distinct_keys({});},"right canonical trap");
    check(trap->canonical_calls==calls,"distinct visitor constructs right key set before left");
}
void null_safe_and_failures(){
    auto a=attr("a"),b=attr("b");auto l=source(a,10,{ExpressionSet({a})}),r=source(b,20,{ExpressionSet({b})});
    auto condition=std::make_shared<EqualNullSafe>(a,b,binding());auto p=join(l,r,std::make_shared<Inner>(),condition);
    rejects([&]{p->stats({});},"native default Literal factory is required");
    StatisticsOptions options;options.distinct_keys.default_literal=defaults;
    check(p->stats(options)==Statistics(200),"NULL-safe extracted Coalesce/IsNull keys do not contain bare attribute unique proof");
    check(p->distinct_keys(options.distinct_keys).empty(),"NULL-safe keys do not invent mathematically equivalent proofs");
    auto extracted=ExtractEquiJoinKeys::unapply(*p,defaults);
    auto qualified_l=source(a,10,{ExpressionSet(extracted->left_keys)}),qualified_r=source(b,20,{ExpressionSet(extracted->right_keys)});
    auto qualified=join(qualified_l,qualified_r,std::make_shared<Inner>(),condition);
    check(qualified->stats(options)==Statistics(30),"exact extracted-key uniqueness can support NULL-safe sum");
    check(qualified->distinct_keys(options.distinct_keys).size()==2,"exact NULL-safe proofs propagated");
    auto bad=source(a,10);bad->fail_keys=true;
    rejects([&]{join(bad,r,std::make_shared<Inner>(),eq(a,b))->stats({});},"keys failed");
    auto bad_stats=source(b,20);bad_stats->fail_stats=true;
    rejects([&]{join(l,bad_stats,std::make_shared<Inner>(),eq(a,b))->stats({});},"stats failed");
}
}
int main(){try{size_only();distinct_propagation();source_evaluation_order();null_safe_and_failures();std::cout<<"Join statistics and distinct-key source contracts passed\n";}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
