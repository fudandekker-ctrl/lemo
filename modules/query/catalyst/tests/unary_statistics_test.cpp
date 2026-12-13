#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/planning_heap.hpp"
#include <iostream>
namespace {
using namespace lemo::catalyst;
template<class T,class... Args> auto make(Args&&... args) {auto access=CurrentAccess::get();return NodeFactory<T>::make(access,std::forward<Args>(args)...);}
template<class Callback,class Captures,class F> auto closure(const Captures &captures,F fn) {auto access=CurrentAccess::get();return Callback::make(access,captures,fn);}
void check(bool b,const char *message){if(!b)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected statistics error");}
class Source final:public LeafNode {
    using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {PreparedOrigin origin;PreparedChildren children;std::tuple<StoredOutput,StatisticsStored,int,bool,bool> fields;};friend struct NodeFactory<Source>;
    static GCArgs prepare(PlanningOwnerAccess &access,Attributes output,Statistics statistics) {return {capture_origin(),prepare_children(access,{}),{FieldCodec<Attributes>::store(access,output),FieldCodec<Statistics>::store(access,std::move(statistics)),0,false,false}};}
    Statistics source_statistics() const {auto access=CurrentAccess::get();return FieldRead<StatisticsStored>::read(access,fields_.get<1>());}
public:
    Source(PlanningOwnerAccess &access,GCArgs &&args) noexcept : LeafNode(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {LeafNode::Trace(v);fields_.Trace(v);}
    Attributes output() const override {if(fields_.get<4>())throw std::runtime_error("output failed");auto access=CurrentAccess::get();return FieldRead<StoredOutput>::read(access,fields_.get<0>());}
    Statistics compute_stats(const StatisticsOptions &) const override {++fields_.get<2>();if(fields_.get<3>())throw std::runtime_error("child stats failed");return source_statistics();}
    int reads() const {return fields_.get<2>();}
    void set_fail(bool value) const {fields_.get<3>()=value;}void set_fail_output(bool value) const {fields_.get<4>()=value;}
    std::string node_name() const override {return "StatisticsSource";}
    std::string arg_string(int32_t) const override {return {};}
    std::string code_arguments() const override {return {};}
    JsonFields json_fields() const override {return {};}
protected:
    Expressions expression_arguments() const override {return {};}
    Ptr copy_with_children(Children children) const override {check(children.empty(),"leaf");auto access=CurrentAccess::get();return make<Source>(FieldRead<StoredOutput>::read(access,fields_.get<0>()),source_statistics());}
    Ptr copy_with_expressions(Expressions expressions) const override {check(expressions.empty(),"leaf");return copy_with_children({});}
    bool same_parameters(const LogicalPlan &other) const override {return this==&other;}size_t parameter_hash() const override {return 0;}
private:mutable PlanningFields<StoredOutput,StatisticsStored,int,bool,bool> fields_;
};
class Counter final:public lemo::execution::PlanningHeapObject {
    struct GCArgs {std::tuple<int> fields;};friend struct NodeFactory<Counter>;static GCArgs prepare(PlanningOwnerAccess &) {return {{0}};}
public:
    Counter(PlanningOwnerAccess &access,GCArgs &&args) noexcept : PlanningHeapObject(access),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override {PlanningHeapObject::Trace(v);fields_.Trace(v);}
    void increment() const {++fields_.get<0>();}int count() const {return fields_.get<0>();}
private:mutable PlanningFields<int> fields_;
};
auto integer(int32_t n){return make<Literal>(duckdb::Value::INTEGER(n));}
auto attr(const char *name){return make<AttributeReference>(name,duckdb::LogicalType::INTEGER);}
void output_sizes_and_widths(){
    auto a=attr("a"),b=attr("b");
    check(EstimationUtils::get_output_size({},2)==16,"zero-column rows retain source overhead");
    check(EstimationUtils::get_output_size({a},0)==1 && EstimationUtils::get_output_size({a},-1)==1,"nonpositive output rows have minimum one byte");
    BigInt huge=BigInt(1)<<90;
    check(EstimationUtils::get_output_size({a},huge)==huge*12,"positive native INTEGER output size preserves arbitrary precision");
    auto source=make<Source>(LogicalPlan::Attributes{a,b},Statistics(240,10,{},true));
    auto projected=make<Project>(Project::ProjectList{a},source);
    check(projected->stats({})==Statistics(180),"Project scales two INTEGER row width 16 to one INTEGER width 12 and drops other fields");
    auto empty=make<Project>(Project::ProjectList{},source);
    check(empty->stats({})==Statistics(120),"zero output columns retain row overhead");
    auto zero=make<Source>(LogicalPlan::Attributes{a,b},Statistics(0,0));
    check(make<Project>(Project::ProjectList{a},zero)->stats({})==Statistics(1),"zero unary size is raised to one");
    auto grouped=make<Aggregate>(Expression::Children{a},Aggregate::AggregateList{a},source);
    check(grouped->stats({})==Statistics(180),"grouped Aggregate uses source unary width ratio");
    auto unread=make<Source>(LogicalPlan::Attributes{a},Statistics(240));unread->set_fail(true);
    auto constant=make<Alias>(Literal::true_literal(),"aggregate_result");
    auto global=make<Aggregate>(Expression::Children{},Aggregate::AggregateList{constant},unread);
    check(global->stats({})==Statistics(9,1) && unread->reads()==0,"global Aggregate estimates exactly one output row without reading child statistics");
    check(make<Aggregate>(Expression::Children{},Aggregate::AggregateList{},unread)->stats({})==Statistics(8,1),"zero-column global Aggregate still has one row");
    check(make<Project>(Project::ProjectList{a},source)->stats({true})==Statistics(120,10,{},true),"CBO Project preserves known cardinality/runtime while recomputing width");
    check(make<Aggregate>(Expression::Children{},Aggregate::AggregateList{},source)->stats({true})==Statistics(8,1),"CBO global Aggregate estimates a single row with known input rows");
}
void row_boundaries(){
    auto a=attr("a");ColumnStat column;column.avg_len=4;column.distinct_count=10;
    auto source=make<Source>(LogicalPlan::Attributes{a},Statistics(120,10,AttributeMap<ColumnStat>({{a,column}})));
    for(bool cbo:{false,true}){
        StatisticsOptions options;options.cbo_enabled=cbo;
        check(make<GlobalLimit>(integer(2),source)->stats(options)==Statistics(24,2),"source global limit below known row count");
        check(make<GlobalLimit>(integer(20),source)->stats(options)==Statistics(120,10),"source global limit above known row count clears column stats");
        check(make<GlobalLimit>(integer(0),source)->stats(options)==Statistics(1,0),"global limit zero");
        check(make<Offset>(integer(2),source)->stats(options)==Statistics(96,8),"source offset below known row count");
        check(make<Offset>(integer(20),source)->stats(options)==Statistics(1,0),"source offset above known row count");
        check(make<Offset>(integer(0),source)->stats(options)==Statistics(120,10),"offset zero clears column statistics");
        check(make<Tail>(integer(1),source)->stats(options)==Statistics(12,1),"source tail one");
        check(make<Tail>(integer(20),source)->stats(options)==Statistics(120,10),"tail above known row count");
        check(make<Tail>(integer(0),source)->stats(options)==Statistics(1,0),"tail zero");
    }
    auto unknown=make<Source>(LogicalPlan::Attributes{a},Statistics(999));
    check(make<GlobalLimit>(integer(2),unknown)->stats({})==Statistics(24,2),"unknown global cardinality uses limit");
    check(make<Tail>(integer(2),unknown)->stats({})==Statistics(24,2),"unknown tail cardinality uses limit");
    check(make<Offset>(integer(2),unknown)->stats({})==Statistics(1,0),"unknown offset cardinality uses zero per source");
    auto odd=make<Source>(LogicalPlan::Attributes{a},Statistics(999,10,{},true));
    check(make<GlobalLimit>(integer(20),odd)->stats({})==Statistics(120,10),"global recomputes output bytes rather than copying mismatched child size/runtime");
    auto local=make<LocalLimit>(integer(2),odd)->stats({});
    check(local==Statistics(999,10,{},true),"local nonzero preserves child total count/bytes/runtime");
    ColumnStat wide;wide.avg_len=10;
    auto wide_source=make<Source>(LogicalPlan::Attributes{a},Statistics(900,10,AttributeMap<ColumnStat>({{a,wide}})));
    check(make<GlobalLimit>(integer(2),wide_source)->stats({})==Statistics(36,2),"global output size consumes child avgLen metadata but does not propagate it");
}
void native_evaluation_boundary(){
    auto a=attr("a");auto child=make<Source>(LogicalPlan::Attributes{a},Statistics(120,10));
    auto expression=make<Alias>(integer(2),"native_constant");
    auto limit=make<GlobalLimit>(expression,child);
    rejects([&]{limit->stats({});},"native constant evaluator is required");
    check(child->reads()==0,"evaluate row boundary before reading child statistics");
    StatisticsOptions options;auto calls=make<Counter>();
    using Captures=std::pair<Expression::Ptr,PlanningBorrow<const Counter>>;
    options.constant_evaluator=closure<ConstantEvaluator>(Captures{expression,calls},[](PlanningOwnerAccess &,const Captures &c,const Expression::Ptr &input){check(input==c.first,"evaluate exact source field");c.second->increment();return ConstantEvaluation::evaluated(duckdb::Value::INTEGER(2));});
    check(limit->stats(options)==Statistics(24,2) && calls->count()==1,"successful retry accepts native evaluator result");
    check(limit->stats({})==Statistics(24,2) && calls->count()==1,"successful cached statistics ignores later evaluator configuration");
    options.constant_evaluator=closure<ConstantEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Ptr &){return ConstantEvaluation::failed(std::make_exception_ptr(std::runtime_error("native evaluation failed")));});
    rejects([&]{make<Tail>(expression,child)->stats(options);},"native evaluation failed");
    options.constant_evaluator=closure<ConstantEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Ptr &){return ConstantEvaluation::not_foldable();});
    rejects([&]{make<Offset>(expression,child)->stats(options);},"not natively evaluable as a constant");
    options.constant_evaluator=closure<ConstantEvaluator>(std::tuple<>{},[](PlanningOwnerAccess &,const std::tuple<> &,const Expression::Ptr &){return ConstantEvaluation::evaluated(duckdb::Value::BIGINT(2));});
    rejects([&]{make<LocalLimit>(expression,child)->stats(options);},"non-NULL native INTEGER");
    auto ordered=make<Source>(LogicalPlan::Attributes{a},Statistics(120,10));ordered->set_fail(true);ordered->set_fail_output(true);
    rejects([&]{make<GlobalLimit>(expression,ordered)->stats({});},"native constant evaluator is required");
    check(ordered->reads()==0,"output inference cannot precede native boundary evaluation");
    rejects([&]{make<Tail>(integer(2),ordered)->stats({});},"child stats failed");
    check(ordered->reads()==1,"source child statistics error precedes output error");
    auto null=make<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    rejects([&]{make<GlobalLimit>(null,child)->stats({});},"non-NULL native INTEGER");
}
}

TEST(CatalystUnaryStatistics, OutputSizesAndWidths) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { output_sizes_and_widths(); });
}

TEST(CatalystUnaryStatistics, RowBoundaries) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { row_boundaries(); });
}

TEST(CatalystUnaryStatistics, NativeEvaluationBoundary) {
    lemo::execution::PlanningHeapHost heap;
    heap.invoke([](PlanningOwnerAccess &) { native_evaluation_boundary(); });
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
