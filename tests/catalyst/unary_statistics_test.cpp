#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool b,const char *message){if(!b)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected statistics error");}
class Source final:public LeafNode {
public:
    Source(Attributes output,Statistics statistics):output_(std::move(output)),statistics_(std::move(statistics)){}
    Attributes output()const override{if(fail_output)throw std::runtime_error("output failed");return output_;}
    Statistics compute_stats(const StatisticsOptions &)const override{++reads;if(fail)throw std::runtime_error("child stats failed");return statistics_;}
    std::string node_name()const override{return "StatisticsSource";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    mutable int reads=0;bool fail=false,fail_output=false;
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf");return std::make_shared<Source>(output_,statistics_);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf");return copy_with_children({});}
    bool same_parameters(const LogicalPlan &other)const override{return this==&other;}
    size_t parameter_hash()const override{return 0;}
private:Attributes output_;Statistics statistics_;
};
auto integer(int32_t n){return std::make_shared<Literal>(duckdb::Value::INTEGER(n));}
auto attr(const char *name){return std::make_shared<AttributeReference>(name,duckdb::LogicalType::INTEGER);}
void output_sizes_and_widths(){
    auto a=attr("a"),b=attr("b");
    check(EstimationUtils::get_output_size({},2)==16,"zero-column rows retain source overhead");
    check(EstimationUtils::get_output_size({a},0)==1 && EstimationUtils::get_output_size({a},-1)==1,"nonpositive output rows have minimum one byte");
    BigInt huge=BigInt(1)<<90;
    check(EstimationUtils::get_output_size({a},huge)==huge*12,"positive native INTEGER output size preserves arbitrary precision");
    auto source=std::make_shared<Source>(LogicalPlan::Attributes{a,b},Statistics(240,10,{},true));
    auto projected=std::make_shared<Project>(Project::ProjectList{a},source);
    check(projected->stats({})==Statistics(180),"Project scales two INTEGER row width 16 to one INTEGER width 12 and drops other fields");
    auto empty=std::make_shared<Project>(Project::ProjectList{},source);
    check(empty->stats({})==Statistics(120),"zero output columns retain row overhead");
    auto zero=std::make_shared<Source>(LogicalPlan::Attributes{a,b},Statistics(0,0));
    check(std::make_shared<Project>(Project::ProjectList{a},zero)->stats({})==Statistics(1),"zero unary size is raised to one");
    auto grouped=std::make_shared<Aggregate>(Expression::Children{a},Aggregate::AggregateList{a},source);
    check(grouped->stats({})==Statistics(180),"grouped Aggregate uses source unary width ratio");
    auto unread=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(240));unread->fail=true;
    auto constant=std::make_shared<Alias>(Literal::true_literal(),"aggregate_result");
    auto global=std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{constant},unread);
    check(global->stats({})==Statistics(9,1) && unread->reads==0,"global Aggregate estimates exactly one output row without reading child statistics");
    check(std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{},unread)->stats({})==Statistics(8,1),"zero-column global Aggregate still has one row");
    check(std::make_shared<Project>(Project::ProjectList{a},source)->stats({true})==Statistics(120,10,{},true),"CBO Project preserves known cardinality/runtime while recomputing width");
    check(std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{},source)->stats({true})==Statistics(8,1),"CBO global Aggregate estimates a single row with known input rows");
}
void row_boundaries(){
    auto a=attr("a");ColumnStat column;column.avg_len=4;column.distinct_count=10;
    auto source=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(120,10,AttributeMap<ColumnStat>({{a,column}})));
    for(bool cbo:{false,true}){
        StatisticsOptions options;options.cbo_enabled=cbo;
        check(std::make_shared<GlobalLimit>(integer(2),source)->stats(options)==Statistics(24,2),"source global limit below known row count");
        check(std::make_shared<GlobalLimit>(integer(20),source)->stats(options)==Statistics(120,10),"source global limit above known row count clears column stats");
        check(std::make_shared<GlobalLimit>(integer(0),source)->stats(options)==Statistics(1,0),"global limit zero");
        check(std::make_shared<Offset>(integer(2),source)->stats(options)==Statistics(96,8),"source offset below known row count");
        check(std::make_shared<Offset>(integer(20),source)->stats(options)==Statistics(1,0),"source offset above known row count");
        check(std::make_shared<Offset>(integer(0),source)->stats(options)==Statistics(120,10),"offset zero clears column statistics");
        check(std::make_shared<Tail>(integer(1),source)->stats(options)==Statistics(12,1),"source tail one");
        check(std::make_shared<Tail>(integer(20),source)->stats(options)==Statistics(120,10),"tail above known row count");
        check(std::make_shared<Tail>(integer(0),source)->stats(options)==Statistics(1,0),"tail zero");
    }
    auto unknown=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(999));
    check(std::make_shared<GlobalLimit>(integer(2),unknown)->stats({})==Statistics(24,2),"unknown global cardinality uses limit");
    check(std::make_shared<Tail>(integer(2),unknown)->stats({})==Statistics(24,2),"unknown tail cardinality uses limit");
    check(std::make_shared<Offset>(integer(2),unknown)->stats({})==Statistics(1,0),"unknown offset cardinality uses zero per source");
    auto odd=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(999,10,{},true));
    check(std::make_shared<GlobalLimit>(integer(20),odd)->stats({})==Statistics(120,10),"global recomputes output bytes rather than copying mismatched child size/runtime");
    auto local=std::make_shared<LocalLimit>(integer(2),odd)->stats({});
    check(local==Statistics(999,10,{},true),"local nonzero preserves child total count/bytes/runtime");
    ColumnStat wide;wide.avg_len=10;
    auto wide_source=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(900,10,AttributeMap<ColumnStat>({{a,wide}})));
    check(std::make_shared<GlobalLimit>(integer(2),wide_source)->stats({})==Statistics(36,2),"global output size consumes child avgLen metadata but does not propagate it");
}
void native_evaluation_boundary(){
    auto a=attr("a");auto child=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(120,10));
    auto expression=std::make_shared<Alias>(integer(2),"native_constant");
    auto limit=std::make_shared<GlobalLimit>(expression,child);
    rejects([&]{limit->stats({});},"native constant evaluator is required");
    check(child->reads==0,"evaluate row boundary before reading child statistics");
    StatisticsOptions options;int calls=0;
    options.constant_evaluator=[&](const Expression::Ptr &input){check(input==expression,"evaluate exact source field");++calls;return ConstantEvaluation::evaluated(duckdb::Value::INTEGER(2));};
    check(limit->stats(options)==Statistics(24,2) && calls==1,"successful retry accepts native evaluator result");
    check(limit->stats({})==Statistics(24,2) && calls==1,"successful cached statistics ignores later evaluator configuration");
    options.constant_evaluator=[](const Expression::Ptr &){return ConstantEvaluation::failed(std::make_exception_ptr(std::runtime_error("native evaluation failed")));};
    rejects([&]{std::make_shared<Tail>(expression,child)->stats(options);},"native evaluation failed");
    options.constant_evaluator=[](const Expression::Ptr &){return ConstantEvaluation::not_foldable();};
    rejects([&]{std::make_shared<Offset>(expression,child)->stats(options);},"not natively evaluable as a constant");
    options.constant_evaluator=[](const Expression::Ptr &){return ConstantEvaluation::evaluated(duckdb::Value::BIGINT(2));};
    rejects([&]{std::make_shared<LocalLimit>(expression,child)->stats(options);},"non-NULL native INTEGER");
    auto ordered=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(120,10));ordered->fail=true;ordered->fail_output=true;
    rejects([&]{std::make_shared<GlobalLimit>(expression,ordered)->stats({});},"native constant evaluator is required");
    check(ordered->reads==0,"output inference cannot precede native boundary evaluation");
    rejects([&]{std::make_shared<Tail>(integer(2),ordered)->stats({});},"child stats failed");
    check(ordered->reads==1,"source child statistics error precedes output error");
    auto null=std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER));
    rejects([&]{std::make_shared<GlobalLimit>(null,child)->stats({});},"non-NULL native INTEGER");
}
}
int main(){try{output_sizes_and_widths();row_boundaries();native_evaluation_boundary();std::cout<<"Unary size-only statistics and native constant contract passed\n";}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
