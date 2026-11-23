#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/stats_estimation/project_estimation.hpp"
#include "cspark/catalyst/plans/logical/stats_estimation/aggregate_estimation.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <iostream>
namespace {
using namespace cspark::catalyst;
void check(bool b,const char *message){if(!b)throw std::runtime_error(message);}
template<class F>void rejects(F f,const char *text){try{f();}catch(const std::exception &e){if(std::string(e.what()).find(text)!=std::string::npos)return;throw;}throw std::runtime_error("expected estimator error");}
class Source final:public LeafNode {
public:
    Source(Attributes output,Statistics statistics):output_(std::move(output)),statistics_(std::move(statistics)){}
    Attributes output()const override{return output_;}
    Statistics stats(const StatisticsOptions &options)const override{++reads;flags.push_back(options.cbo_enabled);if(fail)throw std::runtime_error("child facts failed");return statistics_;}
    std::string node_name()const override{return "CboSourceFixture";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
    mutable int reads=0;mutable std::vector<bool> flags;bool fail=false;
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"leaf");return std::make_shared<Source>(output_,statistics_);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"leaf");return copy_with_children({});}
    bool same_parameters(const LogicalPlan &other)const override{return this==&other;}
    size_t parameter_hash()const override{return 0;}
private:Attributes output_;Statistics statistics_;
};
auto attr(const char *name){return std::make_shared<AttributeReference>(name,duckdb::LogicalType::INTEGER);}
auto literal(int32_t n){return std::make_shared<Literal>(duckdb::Value::INTEGER(n));}
ColumnStat column(BigInt ndv,BigInt nulls=0){ColumnStat c;c.distinct_count=ndv;c.null_count=nulls;c.min=duckdb::Value::INTEGER(1);c.max=duckdb::Value::INTEGER(2);c.avg_len=4;c.max_len=4;c.histogram=Histogram{2,{{1,2,2}}};c.version=7;return c;}
StatisticsOptions cbo(){StatisticsOptions options;options.cbo_enabled=true;return options;}
void project_alias_and_constants(){
    auto a=attr("a"),b=attr("b");auto ca=column(2),cb=column(1);cb.min=duckdb::Value::INTEGER(10);cb.max=cb.min;
    auto child=std::make_shared<Source>(LogicalPlan::Attributes{a,b},Statistics(999,2,AttributeMap<ColumnStat>({{a,ca},{b,cb}}),true));
    auto alias=std::make_shared<Alias>(b,"renamed");auto p=std::make_shared<Project>(Project::ProjectList{a,alias},child);
    auto stats=ProjectEstimation::estimate(*p,cbo());
    check(stats && stats->size_in_bytes==32 && stats->row_count==2 && stats->is_runtime,"source Project uses child copy and output width");
    check(stats->attribute_stats.size()==2 && stats->attribute_stats.get(*a).value()==ca && stats->attribute_stats.get(*alias->to_attribute()).value()==cb,"Attribute alias copies all column fields by ExprId");
    check(!stats->attribute_stats.contains(*b),"original renamed column is removed by output filter");
    check(child->reads==2 && child->flags==std::vector<bool>{true,true},"rowCountsExist then childStats preserves source reads and configuration");
    auto null_alias=std::make_shared<Alias>(std::make_shared<Literal>(duckdb::Value(duckdb::LogicalType::INTEGER)),"nil");
    auto value_alias=std::make_shared<Alias>(std::make_shared<Literal>(duckdb::Value::BIGINT(10)),"ten");
    auto projected=std::make_shared<Project>(Project::ProjectList{a,null_alias,value_alias},child)->stats(cbo());
    auto nil=projected.attribute_stats.get(*null_alias->to_attribute()).value(),value=projected.attribute_stats.get(*value_alias->to_attribute()).value();
    check(projected.size_in_bytes==48 && nil.distinct_count==0 && nil.null_count==2 && !nil.min && !nil.max && nil.avg_len==4 && nil.max_len==4 && nil.version==2 && !nil.histogram,"source NULL constant alias stats");
    check(value.distinct_count==1 && value.null_count==0 && value.min==duckdb::Value::BIGINT(10) && value.max==value.min && value.avg_len==8 && value.max_len==8 && !value.histogram,"source nonNULL constant alias stats");
    auto empty=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(0,0));
    auto nonnull=std::make_shared<Alias>(literal(7),"seven");
    auto empty_stats=std::make_shared<Project>(Project::ProjectList{nonnull},empty)->stats(cbo());
    check(empty_stats.size_in_bytes==1 && empty_stats.row_count==0 && empty_stats.attribute_stats.get(*nonnull->to_attribute())->distinct_count==1,"source retains constant NDV1 even for empty Project output");
    auto first=std::make_shared<Alias>(literal(1),"first"),last=std::make_shared<Alias>(literal(2),"last",first->expr_id());
    auto duplicate=std::make_shared<Project>(Project::ProjectList{first,last},child)->stats(cbo());
    check(duplicate.attribute_stats.size()==1 && duplicate.attribute_stats.get(*first->to_attribute())->min==duckdb::Value::INTEGER(2),"source AttributeMap last alias wins shared ExprId");
}
void aggregate_counts_and_propagation(){
    auto a=attr("a"),b=attr("b");auto alias=std::make_shared<Alias>(a,"group_alias");
    auto make=[&](BigInt rows,ColumnStat ca,ColumnStat cb){return std::make_shared<Source>(LogicalPlan::Attributes{a,b},Statistics(999,rows,AttributeMap<ColumnStat>({{a,ca},{b,cb}}),true));};
    auto child=make(100,column(2),column(3));
    auto grouped=std::make_shared<Aggregate>(Expression::Children{a,b},Aggregate::AggregateList{alias,b},child);
    auto stats=AggregateEstimation::estimate(*grouped,cbo());
    check(stats && stats->row_count==6 && stats->size_in_bytes==96 && !stats->is_runtime,"NDV product and Aggregate new statistics resets runtime");
    check(stats->attribute_stats.get(*alias->to_attribute()).value()==column(2) && stats->attribute_stats.get(*b).value()==column(3),"group aliases propagate full stats without scaling NDV/histogram");
    auto capped=std::make_shared<Aggregate>(Expression::Children{a,b},Aggregate::AggregateList{a,b},make(4,column(2),column(3)))->stats(cbo());
    check(capped.row_count==4 && capped.size_in_bytes==64,"group product capped by child rows");
    auto nulls=std::make_shared<Aggregate>(Expression::Children{a,b},Aggregate::AggregateList{a,b},make(100,column(2,1),column(3,5)))->stats(cbo());
    check(nulls.row_count==12,"one NULL group added per nullable grouping column");
    auto all_null=std::make_shared<Aggregate>(Expression::Children{a,b},Aggregate::AggregateList{a,b},make(100,column(2),column(0,100)))->stats(cbo());
    check(all_null.row_count==2,"allNULL group contributes one rather than zero");
    auto empty=make(0,column(0),column(0));
    check(std::make_shared<Aggregate>(Expression::Children{a},Aggregate::AggregateList{a},empty)->stats(cbo()).row_count==0,"empty grouped input produces zero groups");
    auto one=std::make_shared<Alias>(literal(1),"constant");
    auto global=std::make_shared<Aggregate>(Expression::Children{},Aggregate::AggregateList{one},empty)->stats(cbo());
    check(global.row_count==1 && global.size_in_bytes==12 && global.attribute_stats.get(*one->to_attribute())->distinct_count==1,"empty input global aggregate has one initial-result row");
    BigInt huge=BigInt(1)<<90;
    auto big=std::make_shared<Aggregate>(Expression::Children{a,b},Aggregate::AggregateList{a,b},make(huge*huge,column(huge),column(huge)))->stats(cbo());
    check(big.row_count==huge*huge && big.size_in_bytes==16*huge*huge,"group products and output bytes preserve BigInt");
}
class ConstantProbe final:public UnaryExpression {
public:
    ConstantProbe(Ptr child,bool deterministic=true):UnaryExpression(std::move(child)),deterministic_(deterministic){}
    bool foldable()const override{return true;}
    bool deterministic()const override{return deterministic_;}
    bool nullable()const override{return child()->nullable();}
    duckdb::LogicalType data_type()const override{return child()->data_type();}
    std::string node_name()const override{return "ConstantMetadataProbe";}
    std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}
    JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return std::make_shared<ConstantProbe>(children.at(0),deterministic_);}
    bool same_parameters(const Expression &other)const override{return deterministic_==static_cast<const ConstantProbe &>(other).deterministic_;}
    size_t parameter_hash()const override{return deterministic_;}
private:bool deterministic_;
};
void alias_evaluation_contract(){
    auto expression=std::make_shared<ConstantProbe>(literal(7));auto alias=std::make_shared<Alias>(expression,"native_constant");
    rejects([&]{EstimationUtils::get_alias_stats({alias},{},2);},"native constant evaluator is required");
    int calls=0;ConstantEvaluator evaluator=[&](const Expression::Ptr &input){check(input==expression,"native evaluates exact alias child");++calls;return ConstantEvaluation::evaluated(duckdb::Value::INTEGER(7));};
    auto stats=EstimationUtils::get_alias_stats({alias},{},2,evaluator);
    check(calls==1 && stats.size()==1 && stats[0].second.min==duckdb::Value::INTEGER(7),"native evaluator provides constant alias facts");
    auto random_alias=std::make_shared<Alias>(std::make_shared<ConstantProbe>(literal(7),false),"volatile_constant");
    check(EstimationUtils::get_alias_stats({random_alias},{},2,evaluator).empty() && calls==1,"foldable but nondeterministic alias is never evaluated");
    auto nested=std::make_shared<Alias>(alias,"nested");
    check(EstimationUtils::get_alias_stats({nested},{},2,evaluator).empty() && calls==1,"getAliasStats does not recursively invent facts for nested nonfoldable Alias");
    ConstantEvaluator failed=[](const Expression::Ptr &){return ConstantEvaluation::failed(std::make_exception_ptr(std::runtime_error("native alias evaluation failed")));};
    rejects([&]{EstimationUtils::get_alias_stats({alias},{},0,failed);},"native alias evaluation failed");
    ConstantEvaluator unsupported=[](const Expression::Ptr &){return ConstantEvaluation::not_foldable();};
    rejects([&]{EstimationUtils::get_alias_stats({alias},{},2,unsupported);},"not natively evaluable");
    ConstantEvaluator wrong=[](const Expression::Ptr &){return ConstantEvaluation::evaluated(duckdb::Value::BIGINT(7));};
    rejects([&]{EstimationUtils::get_alias_stats({alias},{},2,wrong);},"native result type differs");
    auto text=std::make_shared<Alias>(std::make_shared<Literal>(duckdb::Value("abc")),"native_string");
    auto string_stats=EstimationUtils::get_alias_stats({text},{},2);
    check(string_stats[0].second.avg_len==24 && string_stats[0].second.max_len==24 && string_stats[0].second.min==duckdb::Value("abc"),"constant lengths use native default layout, not payload length");
}
void none_and_fallback(){
    auto a=attr("a");auto unknown=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(60));
    auto p=std::make_shared<Project>(Project::ProjectList{a},unknown);
    check(!ProjectEstimation::estimate(*p,cbo()),"missing rowCount returns None");
    check(p->stats(cbo())==Statistics(60),"Project None triggers source unary fallback");
    auto constant_alias=std::make_shared<Alias>(std::make_shared<ConstantProbe>(literal(7)),"guarded_alias");
    auto guarded=std::make_shared<Project>(Project::ProjectList{constant_alias},unknown);
    check(guarded->stats(cbo())==Statistics(60),"missing rows fallback never requests constant alias evaluation");
    auto missing=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(60,5));
    auto aggregate=std::make_shared<Aggregate>(Expression::Children{a},Aggregate::AggregateList{a},missing);
    check(!AggregateEstimation::estimate(*aggregate,cbo()) && aggregate->stats(cbo())==Statistics(60),"missing grouping count facts trigger size-only fallback");
    auto incomplete=column(2);incomplete.null_count.reset();
    auto source=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(60,5,AttributeMap<ColumnStat>({{a,incomplete}})));
    check(!AggregateEstimation::estimate(*std::make_shared<Aggregate>(Expression::Children{a},Aggregate::AggregateList{a},source),cbo()),"NDV without nullCount is not enough");
    auto group_alias=std::make_shared<Alias>(a,"group_expression");
    check(!AggregateEstimation::estimate(*std::make_shared<Aggregate>(Expression::Children{group_alias},Aggregate::AggregateList{group_alias},source),cbo()),"source does not infer statistics for nonAttribute grouping expression");
    auto bad=std::make_shared<Source>(LogicalPlan::Attributes{a},Statistics(60,5));bad->fail=true;
    check(EstimationUtils::row_counts_exist({},cbo()),"source forall of empty plans is true");
    check(!EstimationUtils::row_counts_exist({unknown,bad},cbo()) && bad->reads==0,"rowCountsExist short-circuits missing row count");
    rejects([&]{ProjectEstimation::estimate(*std::make_shared<Project>(Project::ProjectList{a},bad),cbo());},"child facts failed");
}
}
int main(){try{project_alias_and_constants();aggregate_counts_and_propagation();alias_evaluation_contract();none_and_fallback();std::cout<<"ProjectEstimation AggregateEstimation and alias facts passed\n";}catch(const std::exception &e){std::cerr<<e.what()<<'\n';return 1;}}
