#include "cspark/catalyst/optimizer/null_down_propagation.hpp"
#include "cspark/catalyst/optimizer/null_propagation.hpp"
#include "cspark/catalyst/optimizer/simplify_conditionals.hpp"
#include "cspark/catalyst/optimizer/prune_filters.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/optimize_in.hpp"
#include "cspark/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/objects/assert_not_null.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_projection.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include <algorithm>
#include <limits>
#include <iostream>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected NullPropagation rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return std::make_shared<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return std::make_shared<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    std::shared_ptr<c::AttributeReference>a=attr("a"),b=attr("b",false);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{a,b});
    c::CastSupport::CastFactory casts(){return [&](Expr child,d::LogicalType target){return compiler.bind_cast(std::make_shared<c::Cast>(child,target));};}
    c::NullPropagation::Bindings counts(){return {[](const c::AggregateFunction &function){return cspark::native_count_role(function)==cspark::NativeCountRole::Arguments;},[&](Expr child){return cspark::bind_native_count(connection,child);}};}
    c::NullPropagation rule(c::NullPropagation::Options options={}){return c::NullPropagation(casts(),counts(),options);}
};
class Input final:public e::LeafExecNode{
public:
    explicit Input(Attrs output):output_(std::move(output)){}
    Attributes output()const override{return output_;}c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return std::make_shared<Input>(output_);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output_==static_cast<const Input&>(other).output_;}
    size_t parameter_hash()const override{return output_.size();}
    BatchRDDPtr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:const Attrs output_;
};
class Inputs final:public e::SparkStrategy{
public:
    std::vector<std::pair<Plan,e::SparkPlan::Ptr>> bindings;
    Candidates apply(const Plan &logical)const override{for(const auto &binding:bindings)if(binding.first==logical)return {binding.second};return {};}
};
class Planner final:public e::SparkPlanner{
public:std::vector<StrategyPtr> configured;std::vector<StrategyPtr> strategies()const override{return configured;}
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const cspark::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<std::string> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=std::make_shared<Input>(leaf->output());auto inputs=std::make_shared<Inputs>();inputs->bindings={{leaf,input_plan}};
    auto planner=std::make_shared<Planner>();planner->configured={inputs,std::make_shared<e::BasicOperators>()};auto prepared=e::exchange::EnsureRequirements().apply(planner->plan(logical).next());
    uint64_t next=1000;cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    cspark::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=cspark::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}


class Unstable final:public c::UnaryExpression{
public:explicit Unstable(Ptr child):UnaryExpression(std::move(child)){}bool deterministic()const override{return false;}d::LogicalType data_type()const override{return child()->data_type();}
    std::string node_name()const override{return "VolatileFixture";}std::string arg_string(size_t)const override{return {};}std::string code_arguments()const override{return {}; }JsonFields json_fields()const override{return {};}
protected:Ptr copy_with_children(Children children)const override{return std::make_shared<Unstable>(children.at(0));}bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
class SourceExecutor final:public c::RuleExecutor<c::LogicalPlan>{
public:explicit SourceExecutor(Fixture &f):f_(f){}
protected:
    std::string name()const override{return "SourceNullDownBatch";}
    std::vector<Batch>batches()const override{
        return {{"AnalysisNodes",once,{std::make_shared<c::EliminateSubqueryAliases>()}},
            {"Null Down Propagation",fixed_point(50),{
                std::make_shared<c::NullPropagation>(f_.casts(),f_.counts()),std::make_shared<c::NullDownPropagation>(),
                std::make_shared<c::ConstantFolding>([&](const Expr &e){return f_.compiler.evaluate_for_folding(e);}),
                std::make_shared<c::SimplifyConditionals>([&](const Expr &l,const Expr &r){return std::dynamic_pointer_cast<const c::EqualNullSafe>(f_.compiler.bind_equality(std::make_shared<c::EqualNullSafe>(l,r)));}),
                std::make_shared<c::BooleanSimplification>(),std::make_shared<c::PruneFilters>()}}};
    }
private:Fixture &f_;
};
Expr comparison(Fixture &f,Expr a,Expr b,int kind){
    std::shared_ptr<const c::BinaryComparison> expression;
    if(kind==0)expression=std::make_shared<c::GreaterThan>(a,b);
    if(kind==1)expression=std::make_shared<c::GreaterThanOrEqual>(a,b);
    if(kind==2)expression=std::make_shared<c::LessThan>(a,b);
    if(kind==3)expression=std::make_shared<c::LessThanOrEqual>(a,b);
    return f.compiler.bind_comparison(expression);
}
Expr null_check(Expr expression,bool positive){return positive?Expr(std::make_shared<c::IsNull>(expression)):Expr(std::make_shared<c::IsNotNull>(expression));}
Expr expected(Expr a,Expr b,bool positive){return positive?Expr(std::make_shared<c::Or>(null_check(a,true),null_check(b,true))):Expr(std::make_shared<c::And>(null_check(a,false),null_check(b,false)));}
void shapes(Fixture &f){
    c::NullDownPropagation rule;
    auto a=attr("x"),b=attr("y"),flag=attr("flag",true,d::LogicalType::BOOLEAN);
    auto leaf=std::make_shared<c::LocalRelation>(Attrs{a,b,flag});
    for(bool positive:{false,true}){
        auto not_expr=std::make_shared<c::Not>(flag);
        check(value(rule.apply(project(null_check(not_expr,positive),leaf)))->fast_equals(*null_check(flag,positive)),"Not null-check propagation");
        auto nested=std::make_shared<c::Not>(std::make_shared<c::Not>(flag));
        auto once=rule.apply(project(null_check(nested,positive),leaf));
        check(value(once)->fast_equals(*null_check(nested->child(),positive)),"downward traversal does not reapply rule to the replaced root");
        check(value(rule.apply(once))->fast_equals(*null_check(flag,positive)),"next pass removes remaining Not");
        for(int kind=0;kind<4;++kind){
            auto input=null_check(comparison(f,a,b,kind),positive),answer=expected(a,b,positive);
            auto bound=std::dynamic_pointer_cast<const c::BinaryComparison>(comparison(f,a,b,kind));
            auto facts=*bound->native_binding();facts.non_null_inputs_produce_non_null=false;auto unproved=bound->with_native_binding(facts);
            check(!bound->fast_equals(*unproved)&&bound->hash_code()!=unproved->hash_code(),"reverse nullability proof participates in immutable comparison identity");
            auto conservative=project(null_check(unproved,positive),leaf);check(rule.apply(conservative)==conservative,"missing native proof preserves legal unsplit expression");
            check(value(rule.apply(project(input,leaf)))->fast_equals(*answer),"four ordering comparisons preserve ordered left reduction");
            auto filter=std::make_shared<c::Filter>(input,leaf);auto optimized=std::dynamic_pointer_cast<const c::Filter>(SourceExecutor(f).execute(filter));
            check(optimized&&optimized->condition()->fast_equals(*answer),"source six-rule batch preserves expected source filter shape");
        }
        for(const auto &unsupported:std::vector<Expr>{f.compiler.bind_equality(std::make_shared<c::EqualTo>(a,b)),f.compiler.bind_equality(std::make_shared<c::EqualNullSafe>(a,b)),f.compiler.bind_cast(std::make_shared<c::Cast>(a,d::LogicalType::BIGINT)),std::make_shared<c::Coalesce>(c::Expression::Children{a,b}),std::make_shared<c::GreaterThan>(a,b)}){
            auto original=project(null_check(unsupported,positive),leaf);check(rule.apply(original)==original,"equality/cast/coalesce/unbound ordering excluded");
        }
        auto failing=f.compiler.bind_cast(std::make_shared<c::Cast>(literal(d::Value("bad")),d::LogicalType::INTEGER));
        auto original=project(null_check(comparison(f,a,failing,0),positive),leaf);
        check(rule.apply(original)==original,"splitting comparison cannot skip throwable later operand");
        auto volatile_boolean=std::make_shared<Unstable>(c::Literal::true_literal());
        auto not_volatile=std::make_shared<c::Not>(volatile_boolean);
        check(value(rule.apply(project(null_check(not_volatile,positive),leaf)))->fast_equals(*null_check(volatile_boolean,positive)),"unary Not preserves exactly one volatile operand occurrence");
        auto volatile_integer=std::make_shared<Unstable>(a);
        auto no_split=project(null_check(comparison(f,volatile_integer,b,0),positive),leaf);
        check(rule.apply(no_split)==no_split,"binary non-deterministic inputs cannot become short circuit");
        auto assertion=std::make_shared<c::AssertNotNull>(flag);
        check(value(rule.apply(project(null_check(std::make_shared<c::Not>(assertion),positive),leaf)))->fast_equals(*null_check(assertion,positive)),"unary Not retains throwable child");
    }
    auto unchanged=project(flag,leaf);check(rule.apply(unchanged)==unchanged,"NULL_CHECK pruning bypasses unrelated trees");
    rejects([&]{rule.apply(nullptr);},"null NullDownPropagation");
}
void union_counterexample(Fixture &f){
    d::child_list_t<d::LogicalType> members{{"a",d::LogicalType::INTEGER}};
    auto type=d::LogicalType::UNION(members);auto a=attr("u",true,type),b=attr("v",true,type);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a,b});
    Rows rows{{d::Value::UNION(members,0,d::Value(d::LogicalType::INTEGER)),d::Value::UNION(members,0,d::Value::INTEGER(1))}};
    auto input=project(null_check(comparison(f,a,b,0),true),leaf),split=project(expected(a,b,true),leaf);
    check(execute_branch(f,input,leaf,rows)!=execute_branch(f,split,leaf,rows),"top-level UNION active-member NULL disproves reverse nullability implication");
    check(c::NullDownPropagation().apply(input)==input,"native UNION cannot use the reverse NULL implication rewrite");
    auto comparison_node=std::dynamic_pointer_cast<const c::BinaryComparison>(comparison(f,a,b,0));
    check(comparison_node->null_intolerant()&&!comparison_node->native_binding()->non_null_inputs_produce_non_null,"NULL propagation and reverse NULL implication are independent facts");
}
void nested_and_collation(Fixture &f){
    auto struct_type=d::LogicalType::STRUCT({{"v",d::LogicalType::INTEGER}});
    auto list_type=d::LogicalType::LIST(d::LogicalType::INTEGER);
    for(const auto &type:std::vector<d::LogicalType>{struct_type,list_type,d::LogicalType::VARCHAR_COLLATION("nocase")}){
        auto a=attr("x",true,type),b=attr("y",true,type);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a,b});
        std::vector<d::Value> values{d::Value(type)};
        if(type.id()==d::LogicalTypeId::STRUCT){values.push_back(d::Value::STRUCT(struct_type,{d::Value(d::LogicalType::INTEGER)}));values.push_back(d::Value::STRUCT(struct_type,{d::Value::INTEGER(1)}));}
        else if(type.id()==d::LogicalTypeId::LIST){values.push_back(d::Value::LIST(d::LogicalType::INTEGER,{d::Value(d::LogicalType::INTEGER)}));values.push_back(d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1)}));}
        else{values.push_back(d::Value("A"));values.push_back(d::Value("a"));}
        Rows rows;for(const auto &left:values)for(const auto &right:values)rows.push_back({left,right});
        for(bool positive:{false,true}){
            auto bound=std::dynamic_pointer_cast<const c::BinaryComparison>(comparison(f,a,b,0));auto original=project(null_check(bound,positive),leaf);auto actual=c::NullDownPropagation().apply(original);
            if(type.id()==d::LogicalTypeId::VARCHAR)check(!bound->native_binding()->non_null_inputs_produce_non_null&&actual==original,"unproved collation transformation retains comparison");
            else check(bound->native_binding()->non_null_inputs_produce_non_null&&actual!=original,"native container top-level validity proof enables split");
            check(execute_branch(f,original,leaf,rows)==execute_branch(f,actual,leaf,rows),"nested-member NULL/collated values preserve native Task results");
        }
    }
}
void default_collation(){
    Fixture f;auto set=f.connection.Query("SET default_collation='nocase'");check(!set->HasError(),"default collation fixture setup");
    auto a=attr("x",true,d::LogicalType::VARCHAR),b=attr("y",true,d::LogicalType::VARCHAR);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a,b});
    auto bound=std::dynamic_pointer_cast<const c::BinaryComparison>(comparison(f,a,b,0));
    check(!bound->native_binding()->non_null_inputs_produce_non_null,"actual binding detects default collation even when type has no collation");
    auto original=project(null_check(bound,true),leaf);check(c::NullDownPropagation().apply(original)==original,"unknown session collation retains native comparison");
}
void native_errors(Fixture &f){
    auto a=attr("x"),text=attr("text",true,d::LogicalType::VARCHAR);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a,text});
    auto cast=f.compiler.bind_cast(std::make_shared<c::Cast>(text,d::LogicalType::INTEGER));
    auto predicate=null_check(comparison(f,a,cast,0),true);
    auto original=std::make_shared<c::Filter>(predicate,leaf);
    auto optimized=c::NullDownPropagation().apply(original);
    check(optimized==original,"throwable FILTER comparison stays intact");
    Rows rows{{d::Value(d::LogicalType::INTEGER),d::Value("bad")}};
    for(const auto &plan:std::vector<Plan>{original,optimized}){
        rejects([&]{execute_branch(f,project(number(1),plan),leaf,rows);},"Could not convert");
    }
}
void native_cases(Fixture &f){
    c::NullDownPropagation rule;
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::DOUBLE}){
        auto a=attr("x",true,type),b=attr("y",true,type);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a,b});Rows rows;
        std::vector<d::Value> values{d::Value(type),d::Value::INTEGER(-1).DefaultCastAs(type),d::Value::INTEGER(0).DefaultCastAs(type),d::Value::INTEGER(1).DefaultCastAs(type)};
        if(type==d::LogicalType::DOUBLE){values.push_back(d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()));values.push_back(d::Value::DOUBLE(std::numeric_limits<double>::infinity()));values.push_back(d::Value::DOUBLE(-0.0));}
        for(const auto &left:values)for(const auto &right:values)rows.push_back({left,right});
        for(int kind=0;kind<4;++kind)for(bool positive:{false,true}){
            auto input=project(null_check(comparison(f,a,b,kind),positive),leaf);auto actual=rule.apply(input);auto answer=project(expected(a,b,positive),leaf);
            check(value(actual)->fast_equals(*value(answer)),"native matrix actually consumes transformed shape");
            auto actual_values=execute_branch(f,actual,leaf,rows);
            check(execute_branch(f,input,leaf,rows)==actual_values&&actual_values==execute_branch(f,answer,leaf,rows),"native ordering NULL/NaN/infinity/signed-zero Task equivalence");
            auto input_filter=project(number(1),std::make_shared<c::Filter>(value(input),leaf));
            auto output_filter=project(number(1),std::make_shared<c::Filter>(value(actual),leaf));
            check(execute_branch(f,input_filter,leaf,rows)==execute_branch(f,output_filter,leaf,rows),"native FILTER selection preserves NULL-check truth cardinality");
        }
    }
    auto flag=attr("flag",true,d::LogicalType::BOOLEAN);auto leaf=std::make_shared<c::LocalRelation>(Attrs{flag});Rows rows{{d::Value(d::LogicalType::BOOLEAN)},{d::Value::BOOLEAN(false)},{d::Value::BOOLEAN(true)},{d::Value::BOOLEAN(true)}};
    for(bool positive:{false,true}){
        auto input=project(null_check(std::make_shared<c::Not>(flag),positive),leaf);auto actual=rule.apply(input);
        check(execute_branch(f,input,leaf,rows)==execute_branch(f,actual,leaf,rows),"native unary NULL Boolean Task equivalence");
    }
}
} // namespace
int main(){try{Fixture f;shapes(f);native_cases(f);native_errors(f);union_counterexample(f);nested_and_collation(f);default_collation();std::cout<<"NullDownPropagation source six-rule batch and 18 native Task cases passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
