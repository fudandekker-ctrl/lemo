#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/optimizer/simplify_binary_comparison.hpp"
#include "lemo/catalyst/optimizer/infer_filters_from_constraints.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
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
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    auto bind(e::PlanningBorrow<const c::BinaryComparison> expression){return compiler.bind_comparison(expression);}
};
auto attr(const char *name,d::LogicalType type=d::LogicalType::INTEGER,bool nullable=true){return planning_node<c::AttributeReference>(name,type,nullable);}
auto leaf(const Attrs &output){return planning_node<c::LocalRelation>(output);}
auto project(Expr expression,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(expression,"value")},child);}
auto filter(Expr condition,Plan child){return planning_node<c::Filter>(condition,child);}
Expr value(const Plan &p){auto projection=planning_cast<const c::Project>(p);check(bool(projection),"expected projection descriptor");return planning_cast<const c::Alias>(projection->project_list()[0])->child();}
std::vector<e::PlanningBorrow<const c::BinaryComparison>> comparisons(Expr a,Expr b){return {planning_node<c::EqualTo>(a,b),planning_node<c::EqualNullSafe>(a,b),planning_node<c::LessThanOrEqual>(a,b),planning_node<c::GreaterThanOrEqual>(a,b),planning_node<c::LessThan>(a,b),planning_node<c::GreaterThan>(a,b)};}
void source_shapes(Fixture &f){
    auto rule=planning_node<c::SimplifyBinaryComparison>();
    for(bool nullable:{false,true}){
        auto a=attr("a",d::LogicalType::INTEGER,nullable);auto relation=leaf({a});auto candidates=comparisons(a,a);
        for(size_t i=0;i<candidates.size();++i){auto expression=f.bind(candidates[i]);auto result=value(rule->apply(project(expression,relation)));
            if(!nullable||i==1)check(result->fast_equals(*(i<4?c::Literal::true_literal():c::Literal::false_literal())),"source self-comparison result");else check(result==expression,"nullable comparison remains without local Filter proof");
            auto condition=planning_node<c::And>(planning_node<c::IsNotNull>(a),expression);auto plan=filter(condition,relation);auto rewritten=planning_cast<const c::Filter>(rule->apply(plan));
            auto expected=planning_node<c::And>(planning_node<c::IsNotNull>(a),i<4?c::Literal::true_literal():c::Literal::false_literal());
            check(rewritten->condition()->fast_equals(*expected),"explicit Filter conjunction non-null proof permits self simplification");
        }
    }
    auto a=attr("nullable");auto relation=leaf({a});auto expression=f.bind(planning_node<c::EqualTo>(a,a));
    auto disjunction=planning_node<c::Or>(planning_node<c::IsNotNull>(a),expression);auto unchanged=filter(disjunction,relation);check(rule->apply(unchanged)==unchanged,"IsNotNull under OR is not a conjunctive non-null proof");
    auto child=filter(planning_node<c::IsNotNull>(a),relation);check(value(rule->apply(project(expression,child)))==expression,"Filter child proof does not leak into parent Project");
    auto zero=planning_node<c::Literal>(d::Value(d::LogicalType::INTEGER));auto ns=f.bind(planning_node<c::EqualNullSafe>(zero,zero));check(value(rule->apply(project(ns,relation)))->fast_equals(*c::Literal::true_literal()),"NULL-safe equality of typed NULL with itself is true");
    auto null_compare=f.bind(planning_node<c::EqualTo>(a,zero));check(value(rule->apply(project(null_compare,relation)))==null_compare,"nonidentical NULL comparison is not NullPropagation");
    auto raw=planning_node<c::EqualTo>(a,a);check(value(rule->apply(project(raw,relation)))==raw,"unbound native domain is not simplified");
}
void boolean_shapes(Fixture &f){
    auto rule=planning_node<c::SimplifyBinaryComparison>();
    for(bool nullable:{false,true})for(bool null_safe:{false,true})for(bool literal_left:{false,true})for(bool truth:{false,true}){
        auto a=attr("boolean",d::LogicalType::BOOLEAN,nullable);auto constant=truth?c::Literal::true_literal():c::Literal::false_literal();Expr l=literal_left?Expr(constant):Expr(a),r=literal_left?Expr(a):Expr(constant);
        auto expression=f.bind(null_safe?e::PlanningBorrow<const c::BinaryComparison>(planning_node<c::EqualNullSafe>(l,r)):e::PlanningBorrow<const c::BinaryComparison>(planning_node<c::EqualTo>(l,r)));
        auto actual=value(rule->apply(project(expression,leaf({a}))));
        if(null_safe&&nullable)check(actual==expression,"nullable null-safe Boolean literal comparison remains");else check(actual->fast_equals(*(truth?Expr(a):Expr(planning_node<c::Not>(a)))),"Boolean equality literal orientation and nullable rule");
    }
    // Both literal sides can match: source true-side branches precede false-side branches.
    auto expression=f.bind(planning_node<c::EqualTo>(c::Literal::true_literal(),c::Literal::false_literal()));
    check(value(rule->apply(project(expression,leaf({}))))->fast_equals(*c::Literal::false_literal()),"first source literal match wins without creating Not(true)");
}
class Unstable final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct c::NodeFactory<Unstable>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr input){return {capture_origin(),prepare_children(access,{input})};}
public:
    Unstable(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic()const override{return false;}
    d::LogicalType data_type()const override{return child()->data_type();}
    bool nullable()const override{return child()->nullable();}
    std::string node_name()const override{return "ComparisonUnstableFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return planning_node<Unstable>(children.at(0));}
    bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
void error_and_stability_shapes(Fixture &f){
    auto rule=planning_node<c::SimplifyBinaryComparison>();auto a=attr("a",d::LogicalType::INTEGER,false);auto unstable=planning_node<Unstable>(a);
    auto comparison=f.bind(planning_node<c::EqualNullSafe>(unstable,unstable));check(value(rule->apply(project(comparison,leaf({a}))))==comparison,"same nondeterministic description is not semantically equal");
    auto raw=attr("raw",d::LogicalType::VARCHAR,false);auto cast=f.compiler.bind_cast(planning_node<c::Cast>(raw,d::LogicalType::INTEGER));auto throwing=f.bind(planning_node<c::EqualNullSafe>(cast,cast));
    check(cast->throwable()&&value(rule->apply(project(throwing,leaf({raw}))))==throwing,"native eager error producer is retained when self comparison would discard both operands");
    auto domain=*throwing->native_binding();domain.can_throw=true;auto fallible=throwing->with_native_binding(domain);check(value(rule->apply(project(fallible,leaf({raw}))))==fallible,"fallible comparison binding is conservatively retained");
    auto b=attr("volatile_bool",d::LogicalType::BOOLEAN);auto volatile_bool=planning_node<Unstable>(b);auto unwrap=f.bind(planning_node<c::EqualTo>(volatile_bool,c::Literal::true_literal()));
    check(value(rule->apply(project(unwrap,leaf({b}))))==volatile_bool,"Boolean unwrapping retains nondeterministic operand rather than discarding it");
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

Rows execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(Inputs::Bindings{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==logical->output().size(),"native comparison output arity");
    for(size_t column=0;column<result->GetTypes().size();++column)
        check(result->GetTypes()[column].EqualsIncludingCollation(logical->output()[column]->data_type()),"native comparison output type");
    Rows values;
    for(size_t i=0;i<result->RowCount();++i){std::vector<d::Value> row;for(size_t column=0;column<result->GetTypes().size();++column)row.push_back(result->Collection().GetValue(column,i));values.push_back(std::move(row));}
    return values;
}


bool same_rows(const Rows &actual,const Rows &expected) {
    if(actual.size()!=expected.size())return false;
    std::vector<bool> matched(expected.size(),false);
    for(const auto &row:actual) {
        bool found=false;
        for(size_t i=0;i<expected.size();++i) {
            if(matched[i]||row.size()!=expected[i].size())continue;
            bool equal=true;
            for(size_t column=0;column<row.size();++column)
                if(!row[column].type().EqualsIncludingCollation(expected[i][column].type())||!d::Value::NotDistinctFrom(row[column],expected[i][column])){equal=false;break;}
            if(equal){matched[i]=true;found=true;break;}
        }
        if(!found)return false;
    }
    return true;
}
void native_matrix(Fixture &f){
    auto rule=planning_node<c::SimplifyBinaryComparison>();
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::DOUBLE,d::LogicalType::BOOLEAN}){
        auto a=attr("a",type,false);auto source=leaf({a});Rows rows;
        if(type==d::LogicalType::INTEGER)rows={{1},{-1},{1}};
        else if(type==d::LogicalType::DOUBLE)rows={{d::Value::DOUBLE(0.0)},{d::Value::DOUBLE(-0.0)},{d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN())},{d::Value::DOUBLE(std::numeric_limits<double>::infinity())}};
        else rows={{d::Value::BOOLEAN(true)},{d::Value::BOOLEAN(false)},{d::Value::BOOLEAN(true)}};
        const auto candidates=comparisons(a,a);
        for(size_t i=0;i<candidates.size();++i){auto original=project(f.bind(candidates[i]),source);auto optimized=rule->apply(original);
            check(dynamic_cast<const c::Literal *>((&*value(optimized))),"native self-comparison matrix must actually fold");
            const Rows expected(rows.size(),{d::Value::BOOLEAN(i<4)});
            check(same_rows(execute_branch(f,original,source,rows),expected)&&same_rows(execute_branch(f,optimized,source,rows),expected),
                "self comparisons match fixed Boolean results including NaN and signed zero");}
    }
    auto b=attr("nullable_bool",d::LogicalType::BOOLEAN);auto source=leaf({b});Rows rows{{d::Value::BOOLEAN(true)},{d::Value::BOOLEAN(false)},{d::Value(d::LogicalType::BOOLEAN)},{d::Value::BOOLEAN(true)}};
    for(bool ns:{false,true})for(bool left:{false,true})for(bool truth:{false,true}){Expr constant=truth?c::Literal::true_literal():c::Literal::false_literal();Expr l=left?constant:Expr(b),r=left?Expr(b):constant;
        auto comparison=f.bind(ns?e::PlanningBorrow<const c::BinaryComparison>(planning_node<c::EqualNullSafe>(l,r)):e::PlanningBorrow<const c::BinaryComparison>(planning_node<c::EqualTo>(l,r)));
        auto original=project(comparison,source);
        const Rows expected{{d::Value::BOOLEAN(truth)},{d::Value::BOOLEAN(!truth)},
            {ns?d::Value::BOOLEAN(false):d::Value(d::LogicalType::BOOLEAN)},{d::Value::BOOLEAN(truth)}};
        check(same_rows(execute_branch(f,original,source,rows),expected)&&same_rows(execute_branch(f,rule->apply(original),source,rows),expected),
            "Boolean literal-side comparisons match fixed nullable/null-safe truth table");
    }
    auto a=attr("nullable_int");auto ints=leaf({a});Rows int_rows{{1},{d::Value(d::LogicalType::INTEGER)},{1},{2}};
    const auto candidates=comparisons(a,a);
    for(size_t i=0;i<candidates.size();++i){auto original=filter(planning_node<c::And>(planning_node<c::IsNotNull>(a),f.bind(candidates[i])),ints);
        const Rows expected=i<4?Rows{{1},{1},{2}}:Rows{};
        check(same_rows(execute_branch(f,original,ints,int_rows),expected)&&same_rows(execute_branch(f,rule->apply(original),ints,int_rows),expected),
            "Filter contextual rewrite matches fixed non-NULL row multiset and multiplicities");}
}
} // namespace

TEST(CatalystSimplifyBinaryComparison, SourceShapes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        source_shapes(f);
    });
}

TEST(CatalystSimplifyBinaryComparison, BooleanShapes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        boolean_shapes(f);
    });
}

TEST(CatalystSimplifyBinaryComparison, ErrorAndStabilityShapes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        error_and_stability_shapes(f);
    });
}

TEST(CatalystSimplifyBinaryComparison, NativeMatrix) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_matrix(f);
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
