#include "cspark/catalyst/optimizer/simplify_binary_comparison.hpp"
#include "cspark/catalyst/optimizer/infer_filters_from_constraints.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/cast.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <iostream>
#include <limits>
namespace {
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    auto bind(std::shared_ptr<const c::BinaryComparison> expression){return compiler.bind_comparison(expression);}
};
auto attr(const char *name,d::LogicalType type=d::LogicalType::INTEGER,bool nullable=true){return std::make_shared<c::AttributeReference>(name,type,nullable);}
auto leaf(const Attrs &output){return std::make_shared<c::LocalRelation>(output);}
auto project(Expr expression,Plan child){return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(expression,"value")},child);}
auto filter(Expr condition,Plan child){return std::make_shared<c::Filter>(condition,child);}
Expr value(const Plan &p){auto projection=std::dynamic_pointer_cast<const c::Project>(p);check(bool(projection),"expected projection descriptor");return std::dynamic_pointer_cast<const c::Alias>(projection->project_list()[0])->child();}
std::vector<std::shared_ptr<const c::BinaryComparison>> comparisons(Expr a,Expr b){return {std::make_shared<c::EqualTo>(a,b),std::make_shared<c::EqualNullSafe>(a,b),std::make_shared<c::LessThanOrEqual>(a,b),std::make_shared<c::GreaterThanOrEqual>(a,b),std::make_shared<c::LessThan>(a,b),std::make_shared<c::GreaterThan>(a,b)};}
void source_shapes(Fixture &f){
    c::SimplifyBinaryComparison rule;
    for(bool nullable:{false,true}){
        auto a=attr("a",d::LogicalType::INTEGER,nullable);auto relation=leaf({a});auto candidates=comparisons(a,a);
        for(size_t i=0;i<candidates.size();++i){auto expression=f.bind(candidates[i]);auto result=value(rule.apply(project(expression,relation)));
            if(!nullable||i==1)check(result->fast_equals(*(i<4?c::Literal::true_literal():c::Literal::false_literal())),"source self-comparison result");else check(result==expression,"nullable comparison remains without local Filter proof");
            auto condition=std::make_shared<c::And>(std::make_shared<c::IsNotNull>(a),expression);auto plan=filter(condition,relation);auto rewritten=std::dynamic_pointer_cast<const c::Filter>(rule.apply(plan));
            auto expected=std::make_shared<c::And>(std::make_shared<c::IsNotNull>(a),i<4?c::Literal::true_literal():c::Literal::false_literal());
            check(rewritten->condition()->fast_equals(*expected),"explicit Filter conjunction non-null proof permits self simplification");
        }
    }
    auto a=attr("nullable");auto relation=leaf({a});auto expression=f.bind(std::make_shared<c::EqualTo>(a,a));
    auto disjunction=std::make_shared<c::Or>(std::make_shared<c::IsNotNull>(a),expression);auto unchanged=filter(disjunction,relation);check(rule.apply(unchanged)==unchanged,"IsNotNull under OR is not a conjunctive non-null proof");
    auto child=filter(std::make_shared<c::IsNotNull>(a),relation);check(value(rule.apply(project(expression,child)))==expression,"Filter child proof does not leak into parent Project");
    auto zero=std::make_shared<c::Literal>(d::Value(d::LogicalType::INTEGER));auto ns=f.bind(std::make_shared<c::EqualNullSafe>(zero,zero));check(value(rule.apply(project(ns,relation)))->fast_equals(*c::Literal::true_literal()),"NULL-safe equality of typed NULL with itself is true");
    auto null_compare=f.bind(std::make_shared<c::EqualTo>(a,zero));check(value(rule.apply(project(null_compare,relation)))==null_compare,"nonidentical NULL comparison is not NullPropagation");
    auto raw=std::make_shared<c::EqualTo>(a,a);check(value(rule.apply(project(raw,relation)))==raw,"unbound native domain is not simplified");
}
void boolean_shapes(Fixture &f){
    c::SimplifyBinaryComparison rule;
    for(bool nullable:{false,true})for(bool null_safe:{false,true})for(bool literal_left:{false,true})for(bool truth:{false,true}){
        auto a=attr("boolean",d::LogicalType::BOOLEAN,nullable);auto constant=truth?c::Literal::true_literal():c::Literal::false_literal();Expr l=literal_left?Expr(constant):Expr(a),r=literal_left?Expr(a):Expr(constant);
        auto expression=f.bind(null_safe?std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualNullSafe>(l,r)):std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualTo>(l,r)));
        auto actual=value(rule.apply(project(expression,leaf({a}))));
        if(null_safe&&nullable)check(actual==expression,"nullable null-safe Boolean literal comparison remains");else check(actual->fast_equals(*(truth?Expr(a):Expr(std::make_shared<c::Not>(a)))),"Boolean equality literal orientation and nullable rule");
    }
    // Both literal sides can match: source true-side branches precede false-side branches.
    auto expression=f.bind(std::make_shared<c::EqualTo>(c::Literal::true_literal(),c::Literal::false_literal()));
    check(value(rule.apply(project(expression,leaf({}))))->fast_equals(*c::Literal::false_literal()),"first source literal match wins without creating Not(true)");
}
class Unstable final:public c::UnaryExpression {
public:explicit Unstable(Ptr child):UnaryExpression(std::move(child)){}bool deterministic()const override{return false;}d::LogicalType data_type()const override{return child()->data_type();}bool nullable()const override{return child()->nullable();}
    std::string node_name()const override{return "ComparisonUnstableFixture";}std::string arg_string(size_t)const override{return {};}std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:Ptr copy_with_children(Children children)const override{return std::make_shared<Unstable>(children.at(0));}bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
void error_and_stability_shapes(Fixture &f){
    c::SimplifyBinaryComparison rule;auto a=attr("a",d::LogicalType::INTEGER,false);auto unstable=std::make_shared<Unstable>(a);
    auto comparison=f.bind(std::make_shared<c::EqualNullSafe>(unstable,unstable));check(value(rule.apply(project(comparison,leaf({a}))))==comparison,"same nondeterministic description is not semantically equal");
    auto raw=attr("raw",d::LogicalType::VARCHAR,false);auto cast=f.compiler.bind_cast(std::make_shared<c::Cast>(raw,d::LogicalType::INTEGER));auto throwing=f.bind(std::make_shared<c::EqualNullSafe>(cast,cast));
    check(cast->throwable()&&value(rule.apply(project(throwing,leaf({raw}))))==throwing,"native eager error producer is retained when self comparison would discard both operands");
    auto domain=*throwing->native_binding();domain.can_throw=true;auto fallible=throwing->with_native_binding(domain);check(value(rule.apply(project(fallible,leaf({raw}))))==fallible,"fallible comparison binding is conservatively retained");
    auto b=attr("volatile_bool",d::LogicalType::BOOLEAN);auto volatile_bool=std::make_shared<Unstable>(b);auto unwrap=f.bind(std::make_shared<c::EqualTo>(volatile_bool,c::Literal::true_literal()));
    check(value(rule.apply(project(unwrap,leaf({b}))))==volatile_bool,"Boolean unwrapping retains nondeterministic operand rather than discarding it");
}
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
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}


void native_matrix(Fixture &f){
    c::SimplifyBinaryComparison rule;int cases=0;
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::DOUBLE,d::LogicalType::BOOLEAN}){
        auto a=attr("a",type,false);auto source=leaf({a});Rows rows;
        if(type==d::LogicalType::INTEGER)rows={{1},{-1},{1}};
        else if(type==d::LogicalType::DOUBLE)rows={{d::Value::DOUBLE(0.0)},{d::Value::DOUBLE(-0.0)},{d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN())},{d::Value::DOUBLE(std::numeric_limits<double>::infinity())}};
        else rows={{d::Value::BOOLEAN(true)},{d::Value::BOOLEAN(false)},{d::Value::BOOLEAN(true)}};
        for(const auto &candidate:comparisons(a,a)){auto original=project(f.bind(candidate),source);auto optimized=rule.apply(original);
            check(dynamic_cast<const c::Literal *>(value(optimized).get()),"native self-comparison matrix must actually fold");
            check(execute_branch(f,original,source,rows)==execute_branch(f,optimized,source,rows),"self comparison differs in complete native Task including NaN and signed zero");++cases;}
    }
    auto b=attr("nullable_bool",d::LogicalType::BOOLEAN);auto source=leaf({b});Rows rows{{d::Value::BOOLEAN(true)},{d::Value::BOOLEAN(false)},{d::Value(d::LogicalType::BOOLEAN)},{d::Value::BOOLEAN(true)}};
    for(bool ns:{false,true})for(bool left:{false,true})for(bool truth:{false,true}){Expr constant=truth?c::Literal::true_literal():c::Literal::false_literal();Expr l=left?constant:Expr(b),r=left?Expr(b):constant;
        auto comparison=f.bind(ns?std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualNullSafe>(l,r)):std::shared_ptr<const c::BinaryComparison>(std::make_shared<c::EqualTo>(l,r)));
        auto original=project(comparison,source);check(execute_branch(f,original,source,rows)==execute_branch(f,rule.apply(original),source,rows),"Boolean NULL literal-side comparison Task mismatch");++cases;
    }
    auto a=attr("nullable_int");auto ints=leaf({a});Rows int_rows{{1},{d::Value(d::LogicalType::INTEGER)},{1},{2}};
    for(const auto &candidate:comparisons(a,a)){auto original=filter(std::make_shared<c::And>(std::make_shared<c::IsNotNull>(a),f.bind(candidate)),ints);
        check(execute_branch(f,original,ints,int_rows)==execute_branch(f,rule.apply(original),ints,int_rows),"Filter contextual non-null rewrite changed NULL/duplicate result");++cases;}
    check(cases==32,"native scenario count changed");
}
} // namespace
int main(){try{Fixture f;source_shapes(f);boolean_shapes(f);error_and_stability_shapes(f);native_matrix(f);std::cout<<"SimplifyBinaryComparison source branches and native Tasks passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
