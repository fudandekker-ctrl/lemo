#include "lemo/catalyst/analysis/ansi_string_promotion_type_coercion.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/analysis/string_literal_type_coercion.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/analysis/string_promotion_type_coercion.hpp"
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include <cmath>
#include <duckdb/execution/expression_executor.hpp>
#include "lemo/native_planning/catalyst_arithmetic.hpp"

#include "lemo/catalyst/expressions/complex_type_extractors.hpp"

#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/in.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/spark_task/region.hpp"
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
#include <iostream>
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected UpdateFields rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};
    explicit Fixture(const char *setup = nullptr) : lease(open(setup)) {}
    lemo::NativePlanningConnection lease;
    d::Connection &connection=*lease.get();
    lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

private:
    lemo::NativePlanningConnection open(const char *setup) {
        auto connection = std::make_unique<d::Connection>(database);
        if (setup) {
            auto result = connection->Query(setup);
            result->Complete();
            if (result->HasError()) result->ThrowError();
        }
        return lemo::NativePlanningConnection::create(std::move(connection));
    }
};
class Input final:public e::LeafExecNode{
    using Stored = typename c::FieldCodec<Attrs>::Stored;
    struct GCArgs { GCBase base; c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Attrs output) {
        auto base = prepare_base(access);
        auto stored = c::FieldCodec<Attrs>::store(access, output);
        return {std::move(base), c::PlanningFields<Stored>(std::make_tuple(std::move(stored)))};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return planning_node<Input>(output());}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output()==static_cast<const Input&>(other).output();}
    size_t parameter_hash()const override{return output().size();}
    e::PlanningRDD::Ptr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:const c::PlanningFields<Stored> fields_;
};
class Inputs final:public e::SparkStrategy{
public:
    using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
private:
    using Stored=typename c::FieldCodec<Bindings>::Stored;
    struct GCArgs { c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Inputs>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const Bindings &bindings){
        return {c::PlanningFields<Stored>(std::make_tuple(c::FieldCodec<Bindings>::store(access,bindings)))};
    }
public:
    Inputs(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
    Candidates apply(const Plan &logical)const override{
        auto access=e::CurrentAccess::get();
        for(const auto &binding:c::FieldRead<Stored>::read(access,fields_.get<0>()))if(binding.first==logical)return {binding.second};
        return {};
    }
private:const c::PlanningFields<Stored> fields_;
};
class Planner final:public e::SparkPlanner{
    using Strategies=std::vector<StrategyPtr>;
    using Stored=typename c::FieldCodec<Strategies>::Stored;
    struct GCArgs { c::PlanningFields<Stored> fields; };
    friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,const Strategies &strategies){
        return {c::PlanningFields<Stored>(std::make_tuple(c::FieldCodec<Strategies>::store(access,strategies)))};
    }
public:
    Planner(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
    std::vector<StrategyPtr> strategies()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
private:const c::PlanningFields<Stored> fields_;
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
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}




using Kind=c::BinaryArithmeticKind;
auto binary(Fixture &f,Kind kind,Expr l,Expr r,c::EvalMode mode=c::EvalMode::Ansi,c::CommutativeOptions options={}) {
    e::PlanningBorrow<const c::BinaryArithmetic> raw;
    if(kind==Kind::Add)raw=planning_node<c::Add>(l,r,mode,c::BinaryArithmetic::Definition{},options);
    else if(kind==Kind::Subtract)raw=planning_node<c::Subtract>(l,r,mode,c::BinaryArithmetic::Definition{},options);
    else raw=planning_node<c::Multiply>(l,r,mode,c::BinaryArithmetic::Definition{},options);
    return lemo::bind_native_binary_arithmetic(f.connection,raw);
}
const char *symbol(Kind kind){return kind==Kind::Add?"+":kind==Kind::Subtract?"-":"*";}
void matrix(Fixture &f){
    for(const auto &name:{"TINYINT","SMALLINT","INTEGER","BIGINT","HUGEINT","UTINYINT","UBIGINT","UHUGEINT","FLOAT","DOUBLE","DECIMAL(9,2)","DECIMAL(18,3)","DECIMAL(38,6)","INTERVAL"}){
        const std::string type=name;const auto value=type=="INTERVAL"?"INTERVAL '1 day'":"1";
        auto input=f.connection.Query("SELECT CAST("+std::string(value)+" AS "+type+") v");check(!input->HasError(),"typed binary fixture");
        const auto native_type=input->GetTypes()[0];auto a=attr("a",true,native_type),b=attr("b",true,native_type);Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
        const auto one=input->Collection().GetValue(0,0);auto missing=d::Value(native_type);Rows rows{{one,one},{missing,one},{one,missing},{missing,missing},{one,one}};
        const auto cast=[&](const d::Value &v){return "CAST("+v.ToSQLString()+" AS "+type+")";};
        std::string values="(VALUES ";for(size_t i=0;i<rows.size();++i){if(i)values+=',';values+='('+cast(rows[i][0])+','+cast(rows[i][1])+')';}values+=") t(a,b)";
        for(auto kind:{Kind::Add,Kind::Subtract,Kind::Multiply}){
            if(type=="INTERVAL"&&kind==Kind::Multiply){rejects([&]{binary(f,kind,a,b);},"source input family");continue;}
            auto oracle=f.connection.Query("SELECT a "+std::string(symbol(kind))+" b FROM "+values);oracle->Complete();
            auto expression=binary(f,kind,a,b);check(expression->resolved(),"binary native expression resolved");
            if(oracle->HasError()){
                bool failed=false;try{execute_branch(f,project(expression,leaf),leaf,rows);}catch(const d::Exception &error){failed=true;check(d::ErrorData(error).Type()==oracle->GetErrorType(),"binary native error class");}check(failed,"binary native preserves failure");
            }else{
                check(expression->data_type().EqualsIncludingCollation(oracle->GetTypes()[0]),"binary native result type");std::vector<std::string> expected;for(size_t i=0;i<oracle->RowCount();++i)expected.push_back(oracle->Collection().GetValue(0,i).ToString());
                check(execute_branch(f,project(expression,leaf),leaf,rows)==expected,"binary Task values/NULL/duplicates agree with native SQL");
            }
            check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"binary empty Task");
        }
    }
}
void mixed_numeric_multiplication(Fixture &f) {
    const auto wide = d::LogicalType::HUGEINT;
    const auto decimal = d::LogicalType::DECIMAL(4, 3);
    auto integral_input = attr("wide", true, wide);
    auto decimal_input = attr("decimal", true, decimal);
    Plan leaf = planning_node<c::LocalRelation>(Attrs{integral_input, decimal_input});
    const Rows rows{
        {d::Value("12").DefaultCastAs(wide), d::Value("1.125").DefaultCastAs(decimal)},
        {d::Value(wide), d::Value("1.125").DefaultCastAs(decimal)},
        {d::Value("12").DefaultCastAs(wide), d::Value(decimal)}
    };
    for (bool reverse : {false, true}) {
        auto expression = reverse ? binary(f, Kind::Multiply, decimal_input, integral_input)
                                  : binary(f, Kind::Multiply, integral_input, decimal_input);
        auto oracle = f.connection.Query(std::string("SELECT ") + (reverse ? "b * a" : "a * b") +
            " FROM (VALUES (12::HUGEINT, 1.125::DECIMAL(4,3)),"
            "(NULL, 1.125::DECIMAL(4,3)), (12::HUGEINT, NULL)) t(a,b)");
        oracle->Complete();
        if (oracle->HasError()) oracle->ThrowError();
        check(expression->resolved() && expression->binding_matches_input() &&
            expression->data_type().EqualsIncludingCollation(oracle->GetTypes()[0]),
            "mixed numeric multiplication retains the actual DuckDB signature");
        std::vector<std::string> expected;
        for (size_t row = 0; row < oracle->RowCount(); ++row)
            expected.push_back(oracle->Collection().GetValue(0, row).ToString());
        check(execute_branch(f, project(expression, leaf), leaf, rows) == expected,
            "both mixed numeric operand orders preserve native values and NULLs");
    }
}

void coercion_and_restore(Fixture &f){
    const auto tiny=d::LogicalType(d::LogicalType::TINYINT);auto a=attr("a",true,tiny);Plan leaf=planning_node<c::LocalRelation>(Attrs{a});
    auto small=binary(f,Kind::Add,a,number(100));check(small->data_type()==tiny&&dynamic_cast<const c::Cast *>(small->right().operator->()),"actual integer literal context creates explicit narrow Cast");
    check(execute_branch(f,project(small,leaf),leaf,Rows{{d::Value::TINYINT(1)}})==std::vector<std::string>{"101"},"literal context survives normalized native kernel");
    const auto original_cast=planning_cast<const c::Cast>(small->right());
    auto changed_literal=original_cast->with_new_children({number(10000)});
    auto stale_literal=planning_cast<const c::BinaryArithmetic>(small->with_new_children({a,changed_literal}));
    check(!stale_literal->binding_matches_input() && !stale_literal->resolved(),"changed integer literal context invalidates native binding");
    auto changed_variable=original_cast->with_new_children({attr("variable")});
    check(!planning_cast<const c::BinaryArithmetic>(small->with_new_children({a,changed_variable}))->binding_matches_input(),"literal context cannot be replaced by arbitrary variable");
    auto large=binary(f,Kind::Add,a,number(10000));check(large->data_type()==d::LogicalType::INTEGER,"out-of-range literal selects wider native domain");
    check(execute_branch(f,project(large,leaf),leaf,Rows{{d::Value::TINYINT(1)}})==std::vector<std::string>{"10001"},"wide literal domain executes");
    auto source=attr("source",true,d::LogicalType::DECIMAL(9,2));
    auto prepared=binary(f,Kind::Add,source,source);
    check(dynamic_cast<const c::Cast *>(prepared->left().operator->()),"Decimal argument widening is explicit");
    auto unconstrained=attr("wider",true,prepared->left()->data_type());
    auto invalid=planning_cast<const c::BinaryArithmetic>(prepared->with_new_children({unconstrained,unconstrained}));
    check(!invalid->binding_matches_input(),"prepared type alone must not erase original Decimal input domain");
    auto try_cast=f.compiler.bind_cast(planning_node<c::Cast>(source,prepared->left()->data_type(),c::CastMode::Try));
    check(!planning_cast<const c::BinaryArithmetic>(prepared->with_new_children({try_cast,try_cast}))->binding_matches_input(),"TRY Cast cannot forge original preparation contract");
    auto rebound=binary(f,Kind::Add,prepared->left(),prepared->right());
    check(!prepared->data_type().EqualsIncludingCollation(rebound->data_type()),"rebind of widened Decimal inputs changes result domain");
    auto first_multi=planning_node<c::MultiCommutativeOp>(c::Expression::Children(prepared->children().begin(),prepared->children().end()),typeid(c::Add),c::EvalMode::Ansi,prepared);
    auto second_multi=planning_node<c::MultiCommutativeOp>(c::Expression::Children(prepared->children().begin(),prepared->children().end()),typeid(c::Add),c::EvalMode::Ansi,rebound);
    check(!first_multi->semantic_equals(*second_multi),"Multi identity includes native logical arguments and result domain");

    auto left=attr("decimal",true,d::LogicalType::DECIMAL(2,1)),right=attr("other",true,d::LogicalType::DECIMAL(3,1));
    auto decimal=binary(f,Kind::Multiply,left,right);check(decimal->data_type()==d::LogicalType::DECIMAL(5,2),"native multiply width differs from Spark plus-one formula");
    auto scale=attr("scale",true,d::LogicalType::DECIMAL(38,30));rejects([&]{binary(f,Kind::Multiply,scale,scale);},"scale");
    Expr frozen;{Fixture producer;frozen=binary(producer,Kind::Add,number(2),number(3));}
    Fixture consumer;check(frozen->fast_equals(*binary(consumer,Kind::Add,number(2),number(3)))&&consumer.compiler.evaluate_constant(frozen)==d::Value::INTEGER(5),"binary structural identity and cross-instance restore");
    d::DuckDB other_database(nullptr);
    d::Connection other_dialect(other_database);
    auto setting=other_dialect.Query("SET dialect_compatibility_mode='spark'");check(!setting->HasError(),"binary dialect fixture");rejects([&]{lemo::restore_native_binary_arithmetic(other_dialect,static_cast<const c::BinaryArithmetic &>(*frozen));},"dialect mismatch");
}
void nested_arithmetic_and_casts(Fixture &f) {
    Expr nested_casts = number(1);
    for (int i = 0; i < 12; ++i) {
        auto incremented = binary(f, Kind::Add, nested_casts, number(1));
        auto widened = f.compiler.bind_cast(planning_node<c::Cast>(incremented, d::LogicalType::BIGINT));
        nested_casts = f.compiler.bind_cast(planning_node<c::Cast>(widened, d::LogicalType::INTEGER));
    }
    check(f.compiler.evaluate_constant(nested_casts) == d::Value::INTEGER(13),
          "deep arithmetic and cast compilation preserves the result");
}
void canonical_contracts(Fixture &f){
    auto a=attr("a",false),b=attr("b",false),c1=attr("c",false);
    for(auto kind:{Kind::Add,Kind::Multiply})for(int threshold:{1,3,10}){
        auto original=binary(f,kind,a,b,c::EvalMode::Ansi,{threshold}),swapped=binary(f,kind,b,a,c::EvalMode::Ansi,{threshold});
        check(original->can_commute()&&original->semantic_equals(*swapped),"proven native pair uses source canonical builder");
        check(original->canonicalized()->data_type()==original->data_type(),"canonical Multi/native pair output type");
    }
    auto decimal_a=attr("da",true,d::LogicalType::DECIMAL(2,1)),decimal_b=attr("db",true,d::LogicalType::DECIMAL(2,1));
    for(auto kind:{Kind::Add,Kind::Multiply})for(int threshold:{1,3,10}){
        auto original=binary(f,kind,decimal_a,decimal_b,c::EvalMode::Ansi,{threshold});
        check(original->can_commute()&&original->semantic_equals(*binary(f,kind,decimal_b,decimal_a,c::EvalMode::Ansi,{threshold})),"exact Decimal pair has canonical native identity");
        check(original->canonicalized()->data_type()==original->data_type(),"Decimal Multi result type remains native");
        auto clone=planning_cast<const c::BinaryArithmetic>(original->clone());check(clone->binding_matches_input()&&clone->fast_equals(*original),"cloned native arithmetic retains complete binding");
    }
    auto different=attr("different",true,d::LogicalType::DECIMAL(3,1));
    check(!binary(f,Kind::Add,decimal_a,different)->can_commute(),"different Decimal source domains remain ordered");
    check(!binary(f,Kind::Subtract,a,b)->semantic_equals(*binary(f,Kind::Subtract,b,a)),"subtract order retained");
    auto real=attr("real",true,d::LogicalType::DOUBLE),other=attr("other",true,d::LogicalType::DOUBLE);
    check(!binary(f,Kind::Add,real,other)->can_commute(),"floating canonical equivalence is not guessed");
    auto nested=binary(f,Kind::Add,a,binary(f,Kind::Add,b,c1));check(!nested->can_commute(),"potentially throwing nested arithmetic is not reassociated");
    rejects([&]{binary(f,Kind::Add,a,b,c::EvalMode::Legacy);},"Spark legacy binary arithmetic");
    check(f.compiler.evaluate_constant(binary(f,Kind::Add,number(INT32_MAX),number(1),c::EvalMode::Try)).IsNull(),
        "existing native TRY Add converts only its arithmetic overflow to NULL");
    auto bound=binary(f,Kind::Add,a,b);auto stale=planning_cast<const c::BinaryArithmetic>(bound->with_new_children({real,b}));check(!stale->resolved(),"binary signature invalidates after type change");
    rejects([&]{lemo::restore_native_binary_arithmetic(f.connection,*stale);},"valid native definition provider");
    check(!planning_node<c::Add>(a,b,c::EvalMode::Legacy,bound->function())->binding_matches_input(),"ANSI definition cannot be reused for legacy descriptor");
    auto maximum=literal(d::Value::MaximumValue(d::LogicalType::INTEGER));
    auto good=binary(f,Kind::Add,maximum,binary(f,Kind::Add,number(1),number(-1)));
    auto bad=binary(f,Kind::Add,binary(f,Kind::Add,maximum,number(1)),number(-1));
    check(f.compiler.evaluate_constant(good)==d::Value::MaximumValue(d::LogicalType::INTEGER),"native add original grouping succeeds");rejects([&]{f.compiler.evaluate_constant(bad);},"Overflow");
    auto mul_good=binary(f,Kind::Multiply,maximum,binary(f,Kind::Multiply,number(2),number(0)));
    auto mul_bad=binary(f,Kind::Multiply,binary(f,Kind::Multiply,maximum,number(2)),number(0));
    check(f.compiler.evaluate_constant(mul_good)==d::Value::INTEGER(0),"native multiply original grouping succeeds");rejects([&]{f.compiler.evaluate_constant(mul_bad);},"Overflow");
    auto x=literal(d::Value::DOUBLE(1e16)),y=literal(d::Value::DOUBLE(-1e16)),one=literal(d::Value::DOUBLE(1));
    auto float_left=binary(f,Kind::Add,binary(f,Kind::Add,x,y),one),float_right=binary(f,Kind::Add,x,binary(f,Kind::Add,y,one));
    check(!d::Value::NotDistinctFrom(f.compiler.evaluate_constant(float_left),f.compiler.evaluate_constant(float_right)),"native floating reassociation counterexample");
}
void native_reassociation_counterexamples(Fixture &f){
    auto a=attr("a",true,d::LogicalType::BIGINT),b=attr("b",true,d::LogicalType::BIGINT),c1=attr("c",true,d::LogicalType::BIGINT);
    lemo::CatalystExpressionCompiler compiler(f.connection,c::AttributeSeq({a,b,c1}));
    auto execute=[&](const Expr &expression,const std::vector<d::Value> &row){
        auto native=compiler.compile(expression);d::DataChunk input,output;
        input.Initialize(d::Allocator::DefaultAllocator(),{row[0].type(),row[1].type(),row[2].type()});
        for(size_t i=0;i<row.size();++i)input.SetValue(i,0,row[i]);input.SetCardinality(1);
        output.Initialize(d::Allocator::DefaultAllocator(),{native->GetReturnType()});
        f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);executor.Execute(input,output);});
        return output.GetValue(0,0);
    };
    for(auto kind:{Kind::Add,Kind::Multiply}){
        auto right=binary(f,kind,a,binary(f,kind,b,c1));auto left=binary(f,kind,binary(f,kind,a,b),c1);
        check(!right->semantic_equals(*left),"native error-sensitive associations keep distinct canonical identities");
        std::vector<d::Value> row{d::Value::MaximumValue(d::LogicalType::BIGINT),d::Value::BIGINT(kind==Kind::Add?1:2),d::Value::BIGINT(kind==Kind::Add?-1:0)};
        check(execute(right,row)==(kind==Kind::Add?row[0]:d::Value::BIGINT(0)),"right-associated native arithmetic succeeds");
        rejects([&]{execute(left,row);},"Overflow");
    }
    auto x=f.connection.Query("SELECT (1e16::DOUBLE + -1e16::DOUBLE) + 1::DOUBLE, 1e16::DOUBLE + (-1e16::DOUBLE + 1::DOUBLE)");
    check(!x->HasError()&&!d::Value::NotDistinctFrom(x->Collection().GetValue(0,0),x->Collection().GetValue(1,0)),"native floating reassociation changes values");
}
void checked_predicate_domain(Fixture &f) {
    auto a=attr("a",true,d::LogicalType::BIGINT),b=attr("b",true,d::LogicalType::BIGINT);
    Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    auto nested=binary(f,Kind::Multiply,binary(f,Kind::Add,a,b),b);
    auto zero=literal(d::Value::BIGINT(0));
    auto comparison=f.compiler.bind_comparison(planning_node<c::GreaterThan>(nested,zero));
    auto constant_product=binary(f,Kind::Multiply,a,literal(d::Value::BIGINT(2)));
    auto projected_comparison=f.compiler.bind_comparison(planning_node<c::GreaterThan>(constant_product,zero));
    rejects([&]{execute_branch(f,project(projected_comparison,leaf),leaf,
        Rows{{d::Value::MaximumValue(d::LogicalType::BIGINT),d::Value::BIGINT(1)}});},"Overflow");
    auto membership=f.compiler.bind_in(planning_node<c::In>(constant_product,c::Expression::Children{zero}));
    rejects([&]{execute_branch(f,project(membership,leaf),leaf,
        Rows{{d::Value::MaximumValue(d::LogicalType::BIGINT),d::Value::BIGINT(1)}});},"Overflow");
    auto filtered=project(a,planning_node<c::Filter>(comparison,leaf));
    check(execute_branch(f,filtered,leaf,Rows{{d::Value::BIGINT(2),d::Value::BIGINT(3)},
        {d::Value(d::LogicalType::BIGINT),d::Value::BIGINT(3)}})==std::vector<std::string>{"2"},
        "nested checked arithmetic preserves WHERE TRUE/UNKNOWN selection");
    rejects([&]{execute_branch(f,filtered,leaf,Rows{{d::Value::MaximumValue(d::LogicalType::BIGINT),d::Value::BIGINT(1)}});},"Overflow");
    auto branch=planning_node<c::If>(c::Literal::false_literal(),comparison,c::Literal::true_literal());
    check(execute_branch(f,project(branch,leaf),leaf,
        Rows{{d::Value::MaximumValue(d::LogicalType::BIGINT),d::Value::BIGINT(1)}})==std::vector<std::string>{"true"},
        "CASE/IF never evaluates checked arithmetic in an unselected branch");
    auto guard=f.compiler.bind_comparison(planning_node<c::GreaterThan>(a,zero));
    auto guarded=project(a,planning_node<c::Filter>(comparison,planning_node<c::Filter>(guard,leaf)));
    check(execute_branch(f,guarded,leaf,Rows{{d::Value::MinimumValue(d::LogicalType::BIGINT),d::Value::BIGINT(2)},
        {d::Value::BIGINT(2),d::Value::BIGINT(3)}})==std::vector<std::string>{"2"},
        "native error barriers retain the candidate domain behind adjacent safe guards");
}
void integral_division_native_task(Fixture &f) {
    auto a=attr("dividend",true,d::LogicalType::BIGINT),b=attr("divisor",true,d::LogicalType::BIGINT);
    Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    auto quotient=lemo::bind_native_binary_arithmetic(f.connection,planning_node<c::IntegralDivide>(a,b));
    auto missing=d::Value(d::LogicalType::BIGINT);
    auto values=execute_branch(f,project(quotient,leaf),leaf,Rows{{d::Value::BIGINT(7),d::Value::BIGINT(2)},{d::Value::BIGINT(-7),d::Value::BIGINT(2)},{missing,d::Value::BIGINT(2)},{d::Value::BIGINT(7),missing}});
    check(values==std::vector<std::string>{"3","-3","NULL","NULL"},"IntegralDivide compiles into existing complete native Task projection without extra materialization");
    rejects([&]{execute_branch(f,project(quotient,leaf),leaf,Rows{{d::Value::BIGINT(1),d::Value::BIGINT(0)}});},"zero");
}
void division_native_task() {
    Fixture f("SET ieee_floating_point_ops=true");
    auto a=attr("numerator",true,d::LogicalType::DOUBLE),b=attr("denominator",true,d::LogicalType::DOUBLE);
    Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    auto quotient=lemo::bind_native_binary_arithmetic(f.connection,planning_node<c::Divide>(a,b));
    auto missing=d::Value(d::LogicalType::DOUBLE);
    auto values=execute_branch(f,project(quotient,leaf),leaf,Rows{{d::Value::DOUBLE(7),d::Value::DOUBLE(2)},{d::Value::DOUBLE(-7),d::Value::DOUBLE(2)},{missing,d::Value::DOUBLE(2)},{d::Value::DOUBLE(7),missing}});
    check(values==std::vector<std::string>{"3.5","-3.5","NULL","NULL"},"Divide compiles into existing complete native Task projection");
    auto oracle=f.connection.Query("SELECT a/b FROM (VALUES (1::DOUBLE,0::DOUBLE),(-1::DOUBLE,0::DOUBLE),(0::DOUBLE,0::DOUBLE),(NULL::DOUBLE,0::DOUBLE)) t(a,b)");
    oracle->Complete();if(oracle->HasError())oracle->ThrowError();std::vector<std::string> expected;
    for(size_t i=0;i<oracle->RowCount();++i)expected.push_back(oracle->Collection().GetValue(0,i).ToString());
    check(execute_branch(f,project(quotient,leaf),leaf,Rows{{d::Value::DOUBLE(1),d::Value::DOUBLE(0)},
        {d::Value::DOUBLE(-1),d::Value::DOUBLE(0)},{d::Value::DOUBLE(0),d::Value::DOUBLE(0)},{missing,d::Value::DOUBLE(0)}})==expected,
        "native Task default division preserves DuckDB Inf/NaN/NULL results");
    Fixture strict_fixture("SET ieee_floating_point_ops=false");
    rejects([&]{execute_branch(strict_fixture,project(quotient,leaf),leaf,{});},"Divide native settings changed");
    auto strict=lemo::bind_native_binary_arithmetic(strict_fixture.connection,planning_node<c::Divide>(a,b));
    rejects([&]{execute_branch(strict_fixture,project(strict,leaf),leaf,Rows{{d::Value::DOUBLE(1),d::Value::DOUBLE(0)}});},"zero");
}
void string_promotion_native_task(Fixture &f) {
    auto access=e::CurrentAccess::get();
    auto a=attr("string_value",true,d::LogicalType::VARCHAR),b=attr("number_value",true,d::LogicalType::INTEGER);
    Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    auto helper=planning_node<c::StringPromotionTypeCoercion>(lemo::native_string_promotion_type_coercion_bindings(access,f.lease));
    auto sum=lemo::bind_native_binary_arithmetic(f.connection,planning_cast<const c::BinaryArithmetic>(helper->apply(planning_node<c::Add>(a,b))));
    auto missing=d::Value(d::LogicalType::VARCHAR);
    auto sums=execute_branch(f,project(sum,leaf),leaf,Rows{{d::Value("1.5"),d::Value::INTEGER(2)},{d::Value("2.25"),d::Value::INTEGER(2)},{missing,d::Value::INTEGER(2)}});
    check(sums==std::vector<std::string>{"3.5","4.25","NULL"},"PromoteStrings Casts compose with arithmetic inside complete native Task");
    auto comparison=f.compiler.bind_comparison(planning_cast<const c::BinaryComparison>(helper->apply(planning_node<c::EqualTo>(a,b))));
    auto predicates=execute_branch(f,project(comparison,leaf),leaf,Rows{{d::Value("2"),d::Value::INTEGER(2)},{d::Value("1"),d::Value::INTEGER(2)},{missing,d::Value::INTEGER(2)}});
    check(predicates==std::vector<std::string>{"true","false","NULL"},"PromoteStrings target Casts feed real native Task comparison");
    rejects([&]{execute_branch(f,project(sum,leaf),leaf,Rows{{d::Value("bad"),d::Value::INTEGER(2)}});},"bad");
}
void ansi_string_promotion_native_task(Fixture &f) {
    auto access=e::CurrentAccess::get();
    auto helper=planning_node<c::AnsiStringPromotionTypeCoercion>(lemo::native_ansi_string_promotion_type_coercion_bindings(access,f.lease));
    auto x=attr("native_double",true,d::LogicalType::DOUBLE);Plan leaf=planning_node<c::LocalRelation>(Attrs{x});
    auto sum=lemo::bind_native_binary_arithmetic(f.connection,planning_cast<const c::BinaryArithmetic>(helper->apply(planning_node<c::Add>(literal(d::Value("2.5")),x))));
    check(execute_branch(f,project(sum,leaf),leaf,Rows{{d::Value::DOUBLE(2.25)},{d::Value::DOUBLE(-1.25)}})==std::vector<std::string>{"4.75","1.25"},"ANSI native input signature and casts compose inside full Task");
    auto start=attr("start",true,d::LogicalType::VARCHAR),days=attr("days",true,d::LogicalType::VARCHAR);Plan dates=planning_node<c::LocalRelation>(Attrs{start,days});
    Expr date=helper->apply(planning_node<c::DateAdd>(start,days));date=helper->apply(date);
    check(execute_branch(f,project(date,dates),dates,Rows{{d::Value("2024-02-28"),d::Value("2")},{d::Value("2024-03-01"),d::Value("-1")},{d::Value(d::LogicalType::VARCHAR),d::Value("1")}})==std::vector<std::string>{"2024-03-01","2024-02-29","NULL"},"ANSI DateAdd string start/day casts remain one native Task projection");
    rejects([&]{execute_branch(f,project(date,dates),dates,Rows{{d::Value("bad"),d::Value("1")}});},"bad");
}
void string_literal_native_task(Fixture &f) {
    auto access=e::CurrentAccess::get();
    auto helper=planning_node<c::StringLiteralTypeCoercion>(lemo::native_string_literal_type_coercion_bindings(access,f.lease));
    auto start=attr("start",true,d::LogicalType::DATE);Plan leaf=planning_node<c::LocalRelation>(Attrs{start});
    for(bool subtract:{false,true}) {
        Expr raw=subtract?Expr(planning_node<c::DateSub>(start,literal(d::Value("2")))):Expr(planning_node<c::DateAdd>(start,literal(d::Value("2"))));
        auto date=helper->apply(raw);auto day=planning_cast<const c::Literal>(date->children()[1]);check(day&&day->data_type()==d::LogicalType::INTEGER,"analysis leaves literal day for full native Task");
        auto expected=subtract?std::vector<std::string>{"2024-02-26","NULL"}:std::vector<std::string>{"2024-03-01","NULL"};
        auto input=f.connection.Query("SELECT DATE '2024-02-28'");input->Complete();if(input->HasError())input->ThrowError();
        check(execute_branch(f,project(date,leaf),leaf,Rows{{input->Collection().GetValue(0,0)},{d::Value(d::LogicalType::DATE)}})==expected,"folded string day and DATE/NULL rows remain one native Task projection");
    }
}
} // namespace
int main(int argc, char **argv) {
    try {
        const bool nested_only = argc == 2 && std::string(argv[1]) == "--nested-arithmetic";
        if (argc != 1 && !nested_only)
            throw std::invalid_argument("expected --nested-arithmetic or no arguments");
        e::PlanningHeapHost host;
        host.invoke([nested_only](e::PlanningOwnerAccess &) {
            Fixture f;
            nested_arithmetic_and_casts(f);
            mixed_numeric_multiplication(f);
            if (nested_only) return;
            matrix(f);
            coercion_and_restore(f);
            canonical_contracts(f);
            native_reassociation_counterexamples(f);
            checked_predicate_domain(f);
            integral_division_native_task(f);
            division_native_task();
            string_promotion_native_task(f);
            ansi_string_promotion_native_task(f);
            string_literal_native_task(f);
        });
        host.close();
        std::cout << "Native binary arithmetic tests passed\n";
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
}
