#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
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
struct Fixture {d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};};
auto attr(const char *name,bool nullable=true){return std::make_shared<c::AttributeReference>(name,d::LogicalType::BOOLEAN,nullable);}
Expr A(Expr a,Expr b){return std::make_shared<c::And>(a,b);}Expr O(Expr a,Expr b){return std::make_shared<c::Or>(a,b);}Expr N(Expr e){return std::make_shared<c::Not>(e);}
auto project(Expr expression,Plan leaf){return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(expression,"value")},leaf);}
Expr value(const Plan &p){return std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(p)->project_list()[0])->child();}
Expr complement(Expr a,bool truth){return std::make_shared<c::If>(std::make_shared<c::IsNull>(a),std::make_shared<c::Literal>(d::Value(d::LogicalType::BOOLEAN)),truth?c::Literal::true_literal():c::Literal::false_literal());}
using Cases=std::vector<std::pair<Expr,Expr>>;
Cases cases(Expr a,Expr b,Expr c1,Expr d1){
    auto t=c::Literal::true_literal(),f=c::Literal::false_literal();
    Cases result{{A(t,a),a},{A(a,t),a},{O(f,a),a},{O(a,f),a},{A(f,a),f},{A(a,f),f},{O(t,a),t},{O(a,t),t},
        {A(a,N(a)),complement(a,false)},{A(N(a),a),complement(a,false)},{O(a,N(a)),complement(a,true)},{O(N(a),a),complement(a,true)},
        {A(a,a),a},{O(a,a),a},
        {A(O(a,b),O(a,c1)),O(a,A(b,c1))},{O(A(a,b),A(a,c1)),A(a,O(b,c1))},
        {A(O(a,b),a),a},{O(A(a,b),a),a},
        {A(O(O(a,b),c1),O(O(a,b),d1)),O(O(a,b),A(c1,d1))},{O(A(A(a,b),c1),A(A(a,b),d1)),A(A(a,b),O(c1,d1))},
        {A(A(a,b),A(a,c1)),A(A(a,b),c1)},{O(O(a,b),O(a,c1)),O(O(a,b),c1)},
        {N(t),f},{N(f),t},{N(O(a,b)),A(N(a),N(b))},{N(A(a,b)),O(N(a),N(b))},{N(N(a)),a},
        {N(std::make_shared<c::IsNull>(a)),std::make_shared<c::IsNotNull>(a)},{N(std::make_shared<c::IsNotNull>(a)),std::make_shared<c::IsNull>(a)}};
    const std::vector<Expr> inputs{A(a,O(N(a),b)),A(a,O(b,N(a))),A(O(N(a),b),a),A(O(b,N(a)),a),O(a,A(N(a),b)),O(a,A(b,N(a))),O(A(N(a),b),a),O(A(b,N(a)),a)};
    const std::vector<Expr> outputs{A(a,b),A(a,b),A(b,a),A(b,a),O(a,b),O(a,b),O(b,a),O(b,a)};
    for(size_t i=0;i<inputs.size();++i)result.push_back({inputs[i],a->nullable()?inputs[i]:outputs[i]});
    return result;
}
struct Helper:public c::PredicateHelper {using c::PredicateHelper::build_balanced_predicate;};
void balanced_contract(){
    auto a=attr("a"),b=attr("b"),c1=attr("c"),d1=attr("d"),e1=attr("e");
    auto built=Helper::build_balanced_predicate({a,b,c1,d1,e1},A);
    check(built->fast_equals(*A(A(A(a,b),A(c1,d1)),e1)),"balanced helper merges adjacent pairs and carries odd tail by rounds");
    check(Helper::build_balanced_predicate({a},A)==a,"single predicate is returned unchanged");
    bool rejected=false;try{Helper::build_balanced_predicate({},A);}catch(const std::invalid_argument &error){rejected=std::string(error.what()).find("nonempty")!=std::string::npos;}check(rejected,"empty balanced predicate input fails source precondition");
}
class StableBatch final:public c::RuleExecutor<c::LogicalPlan>{
protected:std::string name()const override{return "BooleanOnlyFixedPoint";}std::vector<Batch>batches()const override{return {{"Boolean only",fixed_point(50),{std::make_shared<c::BooleanSimplification>()}}};}
};
void source_shapes(){
    c::BooleanSimplification rule;
    for(bool nullable:{false,true}){auto a=attr("a",nullable),b=attr("b",nullable),c1=attr("c",nullable),d1=attr("d",nullable);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a,b,c1,d1});
        for(const auto &test:cases(a,b,c1,d1)){
            auto result=rule.apply(project(test.first,leaf));check(value(result)->fast_equals(*test.second),"Boolean source first-pass shape mismatch");
            auto final=StableBatch().execute(result);check(StableBatch().execute(final)->fast_equals(*final),"Boolean fixed-point stability");
        }
        auto null=std::make_shared<c::Literal>(d::Value(d::LogicalType::BOOLEAN));auto unchanged=project(A(a,null),leaf);check(rule.apply(unchanged)==unchanged,"typed NULL is not a true/false literal");
    }
}
class Unstable final:public c::UnaryExpression{
public:explicit Unstable(Ptr child):UnaryExpression(std::move(child)){}bool deterministic()const override{return false;}d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "BooleanVolatileFixture";}std::string arg_string(size_t)const override{return {};}std::string code_arguments()const override{return {}; }JsonFields json_fields()const override{return {};}
protected:Ptr copy_with_children(Children c)const override{return std::make_shared<Unstable>(c.at(0));}bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
void nondeterminism(){
    c::BooleanSimplification rule;auto a=attr("a"),b=attr("b"),c1=attr("c");auto leaf=std::make_shared<c::LocalRelation>(Attrs{a,b,c1});auto v=std::make_shared<Unstable>(a);
    for(const auto &expr:std::vector<Expr>{A(v,v),O(v,v),A(v,N(v)),O(v,N(v)),A(O(v,b),O(v,c1)),O(A(v,b),A(v,c1))}){
        auto original=project(expr,leaf);check(rule.apply(original)==original,"nondeterministic occurrences do not become semantic common factors or complements");
    }
    check(value(rule.apply(project(A(c::Literal::false_literal(),v),leaf)))->fast_equals(*c::Literal::false_literal()),"literal annihilator follows source even with volatile remaining operand");
    auto renamed=std::dynamic_pointer_cast<const c::Attribute>(a->with_name("A"));
    check(value(rule.apply(project(O(A(a,b),A(renamed,c1)),leaf)))->fast_equals(*A(a,O(b,c1))),"canonical ExprId identity ignores display name in common factor matching");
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



void native_three_valued(Fixture &f){
    c::BooleanSimplification rule;size_t checks=0;
    for(bool nullable:{false,true}){auto a=attr("a",nullable),b=attr("b",nullable),c1=attr("c",nullable),d1=attr("d",nullable);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a,b,c1,d1});
        std::vector<d::Value> values{d::Value::BOOLEAN(false),d::Value::BOOLEAN(true)};if(nullable)values.push_back(d::Value(d::LogicalType::BOOLEAN));Rows rows;
        for(const auto &av:values)for(const auto &bv:values)for(const auto &cv:values)for(const auto &dv:values)rows.push_back({av,bv,cv,dv});
        for(const auto &test:cases(a,b,c1,d1)){auto original=project(test.first,leaf);auto optimized=rule.apply(original);
            auto before=execute_branch(f,original,leaf,rows),after=execute_branch(f,optimized,leaf,rows),expected=execute_branch(f,project(test.second,leaf),leaf,rows);
            check(before==after&&after==expected,"Boolean simplification changed native projection three-valued truth table");++checks;
        }
    }
    check(checks==74,"Boolean source matrix scenario count");
}
void native_negations(Fixture &f){
    c::BooleanSimplification rule;
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::DOUBLE}){
        auto a=std::make_shared<c::AttributeReference>("x",type);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});auto zero=std::make_shared<c::Literal>(type==d::LogicalType::INTEGER?d::Value::INTEGER(0):d::Value::DOUBLE(0));Rows rows;
        if(type==d::LogicalType::INTEGER)rows={{-1},{0},{1},{d::Value(type)}};else rows={{d::Value::DOUBLE(-0.0)},{d::Value::DOUBLE(1)},{d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN())},{d::Value::DOUBLE(std::numeric_limits<double>::infinity())},{d::Value(type)}};
        std::vector<std::shared_ptr<const c::BinaryComparison>> comparisons{std::make_shared<c::GreaterThan>(a,zero),std::make_shared<c::GreaterThanOrEqual>(a,zero),std::make_shared<c::LessThan>(a,zero),std::make_shared<c::LessThanOrEqual>(a,zero)};
        for(const auto &comparison:comparisons){auto bound=f.compiler.bind_comparison(comparison);auto original=project(N(bound),leaf);auto optimized=rule.apply(original);auto inverse=std::dynamic_pointer_cast<const c::BinaryComparison>(value(optimized));
            check(inverse&&inverse->binding_matches_input()&&inverse->native_binding()==bound->native_binding(),"negation retains valid native ordering-family binding");
            if(dynamic_cast<const c::GreaterThan *>(bound.get()))check(dynamic_cast<const c::LessThanOrEqual *>(inverse.get()),"GreaterThan inverse type");
            if(dynamic_cast<const c::GreaterThanOrEqual *>(bound.get()))check(dynamic_cast<const c::LessThan *>(inverse.get()),"GreaterThanOrEqual inverse type");
            if(dynamic_cast<const c::LessThan *>(bound.get()))check(dynamic_cast<const c::GreaterThanOrEqual *>(inverse.get()),"LessThan inverse type");
            if(dynamic_cast<const c::LessThanOrEqual *>(bound.get()))check(dynamic_cast<const c::GreaterThan *>(inverse.get()),"LessThanOrEqual inverse type");
            check(execute_branch(f,original,leaf,rows)==execute_branch(f,optimized,leaf,rows),"native NOT ordering comparison differs for NULL/NaN");
        }
        auto unbound=project(N(comparisons.front()),leaf);check(rule.apply(unbound)==unbound,"unbound ordering comparison does not receive invented native facts");
    }
}
} // namespace
int main(){try{Fixture f;balanced_contract();source_shapes();nondeterminism();native_three_valued(f);native_negations(f);std::cout<<"BooleanSimplification source branches, balanced predicate and native truth tables passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
