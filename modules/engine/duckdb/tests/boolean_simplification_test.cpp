#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
#include <duckdb/planner/operator/logical_expression_get.hpp>
#include <duckdb/planner/operator/logical_dummy_scan.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <iostream>
#include <limits>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Plan=c::LogicalPlan::Ptr;using Expr=c::Expression::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
struct Fixture {d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};};
auto attr(const char *name,bool nullable=true){return planning_node<c::AttributeReference>(name,d::LogicalType::BOOLEAN,nullable);}
Expr A(Expr a,Expr b){return planning_node<c::And>(a,b);}Expr O(Expr a,Expr b){return planning_node<c::Or>(a,b);}Expr N(Expr e){return planning_node<c::Not>(e);}
auto project(Expr expression,Plan leaf){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(expression,"value")},leaf);}
Expr value(const Plan &p){return planning_cast<const c::Alias>(planning_cast<const c::Project>(p)->project_list()[0])->child();}
Expr complement(Expr a,bool truth){return planning_node<c::If>(planning_node<c::IsNull>(a),planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN)),truth?c::Literal::true_literal():c::Literal::false_literal());}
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
        {N(planning_node<c::IsNull>(a)),planning_node<c::IsNotNull>(a)},{N(planning_node<c::IsNotNull>(a)),planning_node<c::IsNull>(a)}};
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
    struct GCArgs{};friend struct c::NodeFactory<StableBatch>;static GCArgs prepare(e::PlanningOwnerAccess &){return {};}
public:StableBatch(e::PlanningOwnerAccess &access,GCArgs &&)noexcept:RuleExecutor(access){}
protected:std::string name()const override{return "BooleanOnlyFixedPoint";}std::vector<Batch>batches()const override{return {{"Boolean only",fixed_point(50),{planning_node<c::BooleanSimplification>()}}};}
};
void source_shapes(){
    auto rule=planning_node<c::BooleanSimplification>();
    for(bool nullable:{false,true}){auto a=attr("a",nullable),b=attr("b",nullable),c1=attr("c",nullable),d1=attr("d",nullable);auto leaf=planning_node<c::LocalRelation>(Attrs{a,b,c1,d1});
        for(const auto &test:cases(a,b,c1,d1)){
            auto result=rule->apply(project(test.first,leaf));check(value(result)->fast_equals(*test.second),"Boolean source first-pass shape mismatch");
            auto final=planning_node<StableBatch>()->execute(result);check(planning_node<StableBatch>()->execute(final)->fast_equals(*final),"Boolean fixed-point stability");
        }
        auto null=planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN));auto unchanged=project(A(a,null),leaf);check(rule->apply(unchanged)==unchanged,"typed NULL is not a true/false literal");
    }
}
class Unstable final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct c::NodeFactory<Unstable>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr input){return {capture_origin(),prepare_children(access,{input})};}
public:
    Unstable(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic()const override{return false;}
    d::LogicalType data_type()const override{return d::LogicalType::BOOLEAN;}
    std::string node_name()const override{return "BooleanVolatileFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return planning_node<Unstable>(children.at(0));}
    bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
void nondeterminism(){
    auto rule=planning_node<c::BooleanSimplification>();auto a=attr("a"),b=attr("b"),c1=attr("c");auto leaf=planning_node<c::LocalRelation>(Attrs{a,b,c1});auto v=planning_node<Unstable>(a);
    for(const auto &expr:std::vector<Expr>{A(v,v),O(v,v),A(v,N(v)),O(v,N(v)),A(O(v,b),O(v,c1)),O(A(v,b),A(v,c1))}){
        auto original=project(expr,leaf);check(rule->apply(original)==original,"nondeterministic occurrences do not become semantic common factors or complements");
    }
    check(value(rule->apply(project(A(c::Literal::false_literal(),v),leaf)))->fast_equals(*c::Literal::false_literal()),"literal annihilator follows source even with volatile remaining operand");
    auto renamed=planning_cast<const c::Attribute>(a->with_name("A"));
    check(value(rule->apply(project(O(A(a,b),A(renamed,c1)),leaf)))->fast_equals(*A(a,O(b,c1))),"canonical ExprId identity ignores display name in common factor matching");
}
class Input final:public e::LeafExecNode {
    using Stored=c::FieldCodec<Attrs>::Stored;
    struct GCArgs{GCBase base;std::tuple<Stored> fields;};friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Attrs output){return {{capture_origin(),prepare_children(access,{})},{c::FieldCodec<Attrs>::store(access,std::move(output))}};}
public:
    Input(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)){}
    Attributes output()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
    void Trace(cppgc::Visitor *visitor)const override{LeafExecNode::Trace(visitor);fields_.Trace(visitor);}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return planning_node<Input>(output());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:c::PlanningFields<Stored> fields_;
};
class Inputs final:public e::SparkStrategy {
public:using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
private:
    using Stored=c::FieldCodec<Bindings>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Inputs>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Bindings values){return {{c::FieldCodec<Bindings>::store(access,std::move(values))}};}
public:
    Inputs(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    Candidates apply(const Plan &logical)const override{auto access=c::CurrentAccess::get();for(const auto &binding:c::FieldRead<Stored>::read(access,fields_.get<0>()))if(binding.first==logical)return {binding.second};return {};}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<Stored> fields_;
};
class Planner final:public e::SparkPlanner {
    using Stored=c::FieldCodec<std::vector<StrategyPtr>>::Stored;
    struct GCArgs{std::tuple<Stored> fields;};friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,std::vector<StrategyPtr> values){return {{c::FieldCodec<std::vector<StrategyPtr>>::store(access,std::move(values))}};}
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    std::vector<StrategyPtr> strategies()const override{auto access=c::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<Stored> fields_;
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const lemo::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<std::string> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}



void native_three_valued(Fixture &f){
    auto rule=planning_node<c::BooleanSimplification>();size_t checks=0;
    for(bool nullable:{false,true}){auto a=attr("a",nullable),b=attr("b",nullable),c1=attr("c",nullable),d1=attr("d",nullable);auto leaf=planning_node<c::LocalRelation>(Attrs{a,b,c1,d1});
        std::vector<d::Value> values{d::Value::BOOLEAN(false),d::Value::BOOLEAN(true)};if(nullable)values.push_back(d::Value(d::LogicalType::BOOLEAN));Rows rows;
        for(const auto &av:values)for(const auto &bv:values)for(const auto &cv:values)for(const auto &dv:values)rows.push_back({av,bv,cv,dv});
        for(const auto &test:cases(a,b,c1,d1)){auto original=project(test.first,leaf);auto optimized=rule->apply(original);
            auto before=execute_branch(f,original,leaf,rows),after=execute_branch(f,optimized,leaf,rows),expected=execute_branch(f,project(test.second,leaf),leaf,rows);
            check(before==after&&after==expected,"Boolean simplification changed native projection three-valued truth table");++checks;
        }
    }
    check(checks==74,"Boolean source matrix scenario count");
}
void native_negations(Fixture &f){
    auto rule=planning_node<c::BooleanSimplification>();
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::DOUBLE}){
        auto a=planning_node<c::AttributeReference>("x",type);auto leaf=planning_node<c::LocalRelation>(Attrs{a});auto zero=planning_node<c::Literal>(type==d::LogicalType::INTEGER?d::Value::INTEGER(0):d::Value::DOUBLE(0));Rows rows;
        if(type==d::LogicalType::INTEGER)rows={{-1},{0},{1},{d::Value(type)}};else rows={{d::Value::DOUBLE(-0.0)},{d::Value::DOUBLE(1)},{d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN())},{d::Value::DOUBLE(std::numeric_limits<double>::infinity())},{d::Value(type)}};
        std::vector<e::PlanningBorrow<const c::BinaryComparison>> comparisons{planning_node<c::GreaterThan>(a,zero),planning_node<c::GreaterThanOrEqual>(a,zero),planning_node<c::LessThan>(a,zero),planning_node<c::LessThanOrEqual>(a,zero)};
        for(const auto &comparison:comparisons){auto bound=f.compiler.bind_comparison(comparison);auto original=project(N(bound),leaf);auto optimized=rule->apply(original);auto inverse=planning_cast<const c::BinaryComparison>(value(optimized));
            check(inverse&&inverse->binding_matches_input()&&inverse->native_binding()==bound->native_binding(),"negation retains valid native ordering-family binding");
            if(dynamic_cast<const c::GreaterThan *>((&*bound)))check(dynamic_cast<const c::LessThanOrEqual *>((&*inverse)),"GreaterThan inverse type");
            if(dynamic_cast<const c::GreaterThanOrEqual *>((&*bound)))check(dynamic_cast<const c::LessThan *>((&*inverse)),"GreaterThanOrEqual inverse type");
            if(dynamic_cast<const c::LessThan *>((&*bound)))check(dynamic_cast<const c::GreaterThanOrEqual *>((&*inverse)),"LessThan inverse type");
            if(dynamic_cast<const c::LessThanOrEqual *>((&*bound)))check(dynamic_cast<const c::GreaterThan *>((&*inverse)),"LessThanOrEqual inverse type");
            const char *op=dynamic_cast<const c::GreaterThan *>((&*bound))?">":
                dynamic_cast<const c::GreaterThanOrEqual *>((&*bound))?">=":
                dynamic_cast<const c::LessThan *>((&*bound))?"<":"<=";
            std::string input="(VALUES ";
            for(size_t i=0;i<rows.size();++i) {
                if(i)input+=",";
                input+="(CAST("+rows[i][0].ToSQLString()+" AS "+type.ToString()+"))";
            }
            input+=") t(x)";
            auto reference=f.connection.Query("SELECT NOT(x "+std::string(op)+" 0) FROM "+input);
            reference->Complete();if(reference->HasError())reference->ThrowError();
            std::vector<std::string> expected;
            for(size_t i=0;i<reference->RowCount();++i)expected.push_back(reference->Collection().GetValue(0,i).ToString());
            check(execute_branch(f,original,leaf,rows)==expected && execute_branch(f,optimized,leaf,rows)==expected,
                  "native NOT ordering comparison differs from independent SQL for NULL/NaN");
        }
        auto unbound=project(N(comparisons.front()),leaf);check(rule->apply(unbound)==unbound,"unbound ordering comparison does not receive invented native facts");
    }
}
} // namespace

TEST(CatalystBooleanSimplification, BalancedContract) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        balanced_contract();
    });
}

TEST(CatalystBooleanSimplification, SourceShapes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        source_shapes();
    });
}

TEST(CatalystBooleanSimplification, Nondeterminism) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        nondeterminism();
    });
}

TEST(CatalystBooleanSimplification, NativeThreeValued) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_three_valued(f);
    });
}

TEST(CatalystBooleanSimplification, NativeNegations) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_negations(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
