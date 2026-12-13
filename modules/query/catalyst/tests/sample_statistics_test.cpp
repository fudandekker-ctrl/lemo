#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <cmath>
#include <iostream>
#include <limits>
#include <utility>
namespace {
template<class T,class... Args> auto make_node(Args &&...args) {
    auto access=lemo::execution::CurrentAccess::get();
    return lemo::catalyst::NodeFactory<T>::make(access,std::forward<Args>(args)...);
}

using namespace lemo::catalyst;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &error){if(std::string(error.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected Sample statistics failure");}
class Source final:public LeafNode {
    struct GCArgs{PreparedOrigin origin;LeafLike<LogicalPlan>::PreparedChildren children;std::tuple<StatisticsStored,StatisticsStored,cppgc::Member<const Attribute>,int,std::vector<bool>,bool> fields;};friend struct lemo::catalyst::NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Statistics ordinary,Statistics cbo){auto origin=capture_origin();auto children=LeafLike<LogicalPlan>::prepare_children(access,{});auto normal=FieldCodec<Statistics>::store(access,std::move(ordinary));auto optimized=FieldCodec<Statistics>::store(access,std::move(cbo));auto attribute=NodeFactory<AttributeReference>::make(access,"a",duckdb::LogicalType::INTEGER);return {std::move(origin),std::move(children),{std::move(normal),std::move(optimized),access.member(attribute),0,std::vector<bool>{},false}};}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *v)const override{LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output()const override{auto access=CurrentAccess::get();return {access.local(fields_.get<2>())};}
    Statistics stats(const StatisticsOptions &options)const override{++fields_.get<3>();fields_.get<4>().push_back(options.cbo_enabled);if(fields_.get<5>())throw std::runtime_error("child statistics failed");auto access=CurrentAccess::get();return FieldRead<StatisticsStored>::read(access,options.cbo_enabled?fields_.get<1>():fields_.get<0>());}
    std::string node_name()const override{return "SampleStatisticalSource";}
    std::string arg_string(int32_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    int reads()const{return fields_.get<3>();}const std::vector<bool> &flags()const{return fields_.get<4>();}void fail()const{fields_.get<5>()=true;}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf");auto access=CurrentAccess::get();return NodeFactory<Source>::make(access,FieldRead<StatisticsStored>::read(access,fields_.get<0>()),FieldRead<StatisticsStored>::read(access,fields_.get<1>()));}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf");return copy_with_children({});}
    bool same_parameters(const LogicalPlan &other)const override{return this==&other;}size_t parameter_hash()const override{return 0;}
private:mutable PlanningFields<StatisticsStored,StatisticsStored,cppgc::Member<const Attribute>,int,std::vector<bool>,bool> fields_;
};
auto source(Statistics stats){return make_node<Source>(stats,stats);}
auto sample(double ratio,const LogicalPlan::Ptr &child,bool replacement=false){return make_node<Sample>(0,ratio,replacement,42,child);}
void source_cases_and_fields(){
    for(bool cbo:{false,true}){
        StatisticsOptions options;options.cbo_enabled=cbo;
        auto known=source(Statistics(120,10));
        check(sample(0.5,known)->stats(options)==Statistics(60,5),"fixed BasicStatsEstimationSuite known-row sample");
        auto unknown=source(Statistics(120));
        check(sample(0.11,unknown)->stats(options)==Statistics(14),"fixed BasicStatsEstimationSuite unknown rows remain unknown");
        check(known->reads()==2 && known->flags()==std::vector<bool>{cbo,cbo},"source performs size and row stats reads with unchanged CBO configuration");
        auto configured=make_node<Source>(Statistics(120,10),Statistics(240,20));
        check(sample(0.5,configured)->stats(options)==(cbo?Statistics(120,10):Statistics(60,5)),"Basic fallback does not force child size-only configuration");
    }
    auto attribute=make_node<AttributeReference>("col",duckdb::LogicalType::INTEGER);ColumnStat col;col.distinct_count=10;
    auto rich=source(Statistics(120,10,AttributeMap<ColumnStat>({{attribute,col}}),true));
    check(sample(1,rich)->stats({})==Statistics(120,10),"ratio one still drops column statistics and runtime flag");
    check(sample(0,rich)->stats({})==Statistics(1,0),"ratio zero clamps bytes only, not rows");
    check(sample(0.5,source(Statistics(0,0)))->stats({})==Statistics(1,0),"empty known input has minimum bytes and known zero rows");
    check(sample(0,source(Statistics(0)))->stats({})==Statistics(1),"zero fraction does not fabricate previously unknown row count");
    check(sample(3.5,rich,true)->stats({})==Statistics(420,35),"replacement ratio above one is not capped");
    check(sample(1.0000005,rich)->stats({})==Statistics(121,11),"accepted epsilon above one is not silently capped");
    check(sample(-0.0000005,source(Statistics(10000000,10000000)))->stats({})==Statistics(-5,-5),"accepted epsilon negative does not acquire non-source nonnegative clamps");
    check(sample(-0.0000005,source(Statistics(1,1)))->stats({})==Statistics(1,0),"negative fractional products use CEILING, bytes zero alone becomes one");
    auto subtraction=make_node<Sample>(0.1,0.3,false,0,source(Statistics(BigInt("100000000000000000"),BigInt("100000000000000000"))));
    check(subtraction->stats({})==Statistics(BigInt("19999999999999998"),BigInt("19999999999999998")),"ratio subtraction occurs in Double before native decimal conversion");
}
void decimal_context(){
    const BigInt count("10000000000000000000000000000000000000001");
    check(EstimationUtils::ceil_count_product(count,0.1)==BigInt("1000000000000000000000000000000000000001"),"large count is never rounded through Double");
    check(EstimationUtils::ceil_count_product(count,0.3333333333333333)==BigInt("3333333333333333000000000000000000000001"),"native decimal ratio is not the exact binary floating fraction");
    const BigInt boundary("10000000000000000000000000000000000000000000000000000000000000000000000000049");
    check(EstimationUtils::ceil_count_product(boundary,0.12345678901234566)==BigInt("1234567890123456600000000000000000000000000000000000000000000000000000000006"),"LEFT decimal context HALF_EVEN precedes ceil; exact rational ceil would end in 7");
    const BigInt base("10000000000000000000000000000000000000000000000000000000000000000000000000000");
    const BigInt answer("15000000000000000000000000000000000000000000000000000000000000000000000000000");
    check(EstimationUtils::ceil_count_product(base+1,1.5)==answer+2,"half-even tie with odd quotient rounds up");
    check(EstimationUtils::ceil_count_product(base+3,1.5)==answer+4,"half-even tie with even quotient rounds down before ceil");
    check(EstimationUtils::ceil_count_product(BigInt(3),0.5)==2 && EstimationUtils::ceil_count_product(BigInt(-3),0.5)==-1,"signed CEILING differs from truncation and floor");
    check(EstimationUtils::ceil_count_product(1,1e100)==BigInt("1"+std::string(100,'0')),"positive scientific exponent remains arbitrary precision");
    check(EstimationUtils::ceil_count_product(1,std::numeric_limits<double>::denorm_min())==1,"native subnormal scientific text remains nonzero before ceil");
    check(EstimationUtils::ceil_count_product(100,-0.0)==0,"negative zero decimal text produces zero count");
    auto actual=sample(0.12345678901234566,source(Statistics(boundary,boundary)))->stats({});
    const BigInt expected("1234567890123456600000000000000000000000000000000000000000000000000000000006");
    check(actual==Statistics(expected,expected),"visitor applies same exact decimal context to bytes and known rows");
}
void failures(){
    auto child=source(Statistics(0,0));
    auto infinite=sample(std::numeric_limits<double>::infinity(),child,true);
    rejects([&]{infinite->stats({});},"non-finite statistics ratio");
    check(child->reads()==1,"source reads child bytes before rejecting non-finite decimal ratio, even for count zero");
    child->fail();
    rejects([&]{infinite->stats({});},"child statistics failed");
    rejects([&]{EstimationUtils::ceil_count_product(1,std::numeric_limits<double>::quiet_NaN());},"non-finite statistics ratio");
}
}

TEST(CatalystSampleStatistics, SourceCasesAndFields) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { source_cases_and_fields(); });
}

TEST(CatalystSampleStatistics, DecimalContext) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { decimal_context(); });
}

TEST(CatalystSampleStatistics, Failures) {
    lemo::execution::PlanningHeapHost host;
    host.invoke([](PlanningOwnerAccess &) { failures(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
