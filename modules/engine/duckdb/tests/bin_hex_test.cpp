#include "gtest_runner.hpp"
#include "lemo/native_planning/catalyst_math.hpp"
#include <cmath>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <limits>
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"

#include "lemo/catalyst/expressions/complex_type_extractors.hpp"

#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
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
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using Access=e::PlanningOwnerAccess;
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
    lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    d::Connection &connection=*lease.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
auto make_folding(Fixture &fixture){
    auto access=e::CurrentAccess::get();
    using Captures=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>>;
    auto evaluator=c::ConstantEvaluator::make(access,Captures{c::qualify_native(fixture.lease)},
        [](Access &,const Captures &values,const Expr &expression)->c::ConstantEvaluation{
            lemo::CatalystExpressionCompiler compiler(*std::get<0>(values).get().get(),c::AttributeSeq({}));
            return compiler.evaluate_for_folding(expression);
        });
    return planning_node<c::ConstantFolding>(evaluator);
}
class Input final:public e::LeafExecNode{
    using Stored=typename c::FieldCodec<Attrs>::Stored;
    using Fields=c::PlanningFields<Stored>;
    struct GCArgs{GCBase base;Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Input>;
    static GCArgs prepare(Access &access,Attrs output){
        auto base=prepare_base(access);
        auto fields=c::FieldCodec<Attrs>::store(access,output);
        return {std::move(base),Fields(std::make_tuple(std::move(fields)))};
    }
public:
    Input(Access &access,GCArgs &&args)noexcept:LeafExecNode(access,std::move(args.base)),fields_(std::move(args.fields)){}
    Attributes output()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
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
private:Fields fields_;
};
class Inputs final:public e::SparkStrategy{
    using Bindings=std::vector<std::pair<Plan,e::SparkPlan::Ptr>>;
    using Stored=typename c::FieldCodec<Bindings>::Stored;
    using Fields=c::PlanningFields<Stored>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Inputs>;
    static GCArgs prepare(Access &access,Bindings bindings){return {Fields(std::make_tuple(c::FieldCodec<Bindings>::store(access,bindings)))};}
public:
    Inputs(Access &access,GCArgs &&args)noexcept:SparkStrategy(access),fields_(std::move(args.fields)){}
    Candidates apply(const Plan &logical)const override{
        auto access=e::CurrentAccess::get();
        for(const auto &binding:fields_.get<0>())if(access.same_identity(access.local(binding.first),logical))return {access.local(binding.second)};
        return {};
    }
    void Trace(cppgc::Visitor *visitor)const override{SparkStrategy::Trace(visitor);fields_.Trace(visitor);}
private:Fields fields_;
};
class Planner final:public e::SparkPlanner{
    using Strategies=std::vector<StrategyPtr>;
    using Stored=typename c::FieldCodec<Strategies>::Stored;
    using Fields=c::PlanningFields<Stored>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Planner>;
    static GCArgs prepare(Access &access,Strategies strategies){return {Fields(std::make_tuple(c::FieldCodec<Strategies>::store(access,strategies)))};}
public:
    Planner(Access &access,GCArgs &&args)noexcept:SparkPlanner(access),fields_(std::move(args.fields)){}
    Strategies strategies()const override{auto access=e::CurrentAccess::get();return c::FieldRead<Stored>::read(access,fields_.get<0>());}
    void Trace(cppgc::Visitor *visitor)const override{SparkPlanner::Trace(visitor);fields_.Trace(visitor);}
private:Fields fields_;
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
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(std::vector<std::pair<Plan,e::SparkPlan::Ptr>>{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}




auto factorial(Fixture &f,Expr child){return lemo::bind_native_factorial(f.connection,planning_node<c::Factorial>(child));}
enum class Kind { Bin, Hex };
Expr encoding(Fixture &f,Kind kind,Expr child){if(kind==Kind::Bin)return lemo::bind_native_bin(f.connection,planning_node<c::Bin>(child));return lemo::bind_native_hex(f.connection,planning_node<c::Hex>(child));}
const char *name(Kind kind){return kind==Kind::Bin?"bin":"hex";}
void compare(Fixture &f,Kind kind,const std::string &type,const std::vector<std::string> &inputs){
    std::string values="(VALUES ";for(size_t i=0;i<inputs.size();++i){if(i)values+=',';values+="(CAST("+inputs[i]+" AS "+type+"))";}values+=") t(v)";
    auto input=f.connection.Query("SELECT v FROM "+values);check(!input->HasError(),"encoding input fixture");auto v=attr("v",true,input->GetTypes()[0]);Plan leaf=planning_node<c::LocalRelation>(Attrs{v});Rows rows;
    for(size_t i=0;i<input->RowCount();++i)rows.push_back({input->Collection().GetValue(0,i)});
    auto expected=f.connection.Query(std::string("SELECT ")+name(kind)+"(v) FROM "+values);expected->Complete();
    Expr expression;try{expression=encoding(f,kind,v);}catch(const d::Exception &error){check(expected->HasError()&&d::ErrorData(error).Type()==expected->GetErrorType(),"encoding native overload rejection matches SQL");return;}
    check(!expected->HasError(),"encoding admitted native overload");check(expression->data_type().EqualsIncludingCollation(expected->GetTypes()[0]),"encoding native result type");
    std::vector<std::string> result;for(size_t i=0;i<expected->RowCount();++i)result.push_back(expected->Collection().GetValue(0,i).ToString());
    check(execute_branch(f,project(expression,leaf),leaf,rows)==result,"encoding complete Task values/NULL/duplicates");
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"encoding empty Task");
}
void matrix(Fixture &f){
    for(auto kind:{Kind::Bin,Kind::Hex}){
        for(auto type:{"TINYINT","SMALLINT","INTEGER","BIGINT","HUGEINT"})compare(f,kind,type,{"0","1","-1","28","NULL","28"});
        for(auto type:{"UTINYINT","USMALLINT","UINTEGER","UBIGINT","UHUGEINT"})compare(f,kind,type,{"0","1","28","NULL","28"});
        compare(f,kind,"BIGINT",{"'-9223372036854775808'","'9223372036854775807'","-100800200404","100800200404"});
        compare(f,kind,"HUGEINT",{"'-170141183460469231731687303715884105728'","'170141183460469231731687303715884105727'"});
        compare(f,kind,"UHUGEINT",{"'340282366920938463463374607431768211455'"});
        compare(f,kind,"BIGNUM",{"'10000000000000000000000000000000000000000'","'-10000000000000000000000000000000000000000'","NULL"});
        compare(f,kind,"VARCHAR",{"''","'13'","'Spark SQL'","'三重的'","'goo'||chr(0)||'se'","NULL","'Spark SQL'"});
        compare(f,kind,"BLOB",{"unhex('000080ff')","encode('三重的')","''","NULL"});
        for(auto type:{"FLOAT","DOUBLE","DECIMAL(9,2)"})compare(f,kind,type,{"1","NULL"});
    }
}
class Lookalike final:public c::NativeBinHexDefinition{
    using Fields=c::PlanningFields<cppgc::Member<const c::NativeBinHexDefinition>>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Lookalike>;
    static GCArgs prepare(Access &access,e::PlanningBorrow<const c::NativeBinHexDefinition> original){return {Fields(std::make_tuple(access.member(original)))};}
    e::PlanningBorrow<const c::NativeBinHexDefinition> original()const{auto access=e::CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    Lookalike(Access &access,GCArgs &&args)noexcept:NativeBinHexDefinition(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{NativeBinHexDefinition::Trace(visitor);fields_.Trace(visitor);}

    c::BinHexKind kind()const override{return original()->kind();}bool null_intolerant()const override{return original()->null_intolerant();}
    std::vector<c::AnnotatedType> input_types()const override{return original()->input_types();}
    const c::AnnotatedType &result_type()const override{return original()->result_type();}
    const std::string &debug_name()const override{return original()->debug_name();}
    bool result_nullable()const override{return original()->result_nullable();}
    bool deterministic()const override{return original()->deterministic();}bool throwable()const override{return original()->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original()->hash_code();}
private:Fields fields_;
};
void contracts(Fixture &f){
    c::Origin origin;origin.line=11;auto raw=c::CurrentOrigin::with_origin(origin,[&]{return planning_node<c::Hex>(literal(d::Value("Spark SQL")));});
    const c::TreeNodeTag<std::string> tag{"encoding-test"};raw->set_tag_value(tag,std::string("kept"));check(!raw->resolved(),"raw permanent Hex is unresolved");
    auto hex=lemo::bind_native_hex(f.connection,raw);check(hex->origin().line==origin.line&&hex->get_tag_value(tag)==std::optional<std::string>{"kept"},"Hex binding retains Origin/tags");
    check(dynamic_cast<const c::DefaultStringProducingExpression *>(hex.operator->())&&hex->foldable()&&hex->null_intolerant(),"Hex retains source string result trait");
    check(!hex->nullable()&&hex->data_type()==d::LogicalType::VARCHAR,"direct native Hex result preserves non-NULL input");
    check(f.compiler.evaluate_constant(hex)==d::Value("537061726B2053514C"),"source Hex string example exact bytes");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Hex,literal(d::Value("三重的"))))==d::Value("E4B889E9878DE79A84"),"source Unicode Hex example");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Hex,literal(d::Value::BIGINT(-28))))==d::Value("FFFFFFFFFFFFFFE4"),"source signed-long Hex example");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Bin,literal(d::Value::BIGINT(13))))==d::Value("1101"),"source Bin integer example");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Bin,literal(d::Value("13"))))==d::Value("0011000100110011"),"native Bin string input encodes bytes instead of parsing integer");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Bin,literal(d::Value::HUGEINT(-1))))==d::Value(std::string(128,'1')),"native Bin retains 128-bit integer width");
    check(f.compiler.evaluate_constant(encoding(f,Kind::Hex,literal(d::Value::HUGEINT(-1))))==d::Value(std::string(32,'F')),"native Hex retains 128-bit integer width");
    auto bin=lemo::bind_native_bin(f.connection,planning_node<c::Bin>(literal(d::Value("Spark SQL"))));check(dynamic_cast<const c::DefaultStringProducingExpression *>(bin.operator->()),"Bin source trait identity");
    check(bin->clone()->fast_equals(*bin)&&hex->clone()->fast_equals(*hex),"encoding clone retains definition");
    auto wrong=hex->with_native_definition(bin->function());check(!wrong->binding_matches_input(),"Bin definition cannot be installed on Hex");
    auto stale=planning_cast<const c::Hex>(hex->with_new_children({literal(d::Value::BIGINT(13))}));check(!stale->binding_matches_input(),"encoding input type change invalidates signature");rejects([&]{lemo::restore_native_hex(f.connection,*stale);},"valid native definition provider");
    auto fake=planning_node<c::Hex>(hex->child(),planning_node<Lookalike>(hex->function()));check(fake->binding_matches_input(),"encoding lookalike metadata");rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
    for(auto kind:{Kind::Bin,Kind::Hex}){
        auto variable=attr("v",true,d::LogicalType::VARCHAR);Plan leaf=planning_node<c::LocalRelation>(Attrs{variable});
        auto nested=encoding(f,kind,planning_node<c::If>(c::Literal::true_literal(),variable,literal(d::Value(""))));
        check(execute_branch(f,project(nested,leaf),leaf,Rows{{d::Value("A")},{d::Value(d::LogicalType::VARCHAR)}})==std::vector<std::string>{kind==Kind::Bin?"01000001":"41","NULL"},"encoding compiles full child expression");
        rejects([&]{encoding(f,kind,literal(d::Value::INTERVAL(0,1,0)));},"input family");
    }
}
bool null_cast(d::Vector &,d::Vector &result,d::idx_t count,d::CastParameters &){result.Reference(d::Value(result.GetType()),d::count_t(count));return true;}
void custom_cast(){
    Fixture f;d::CastFunctionSet::Get(*f.connection.context).RegisterCastFunction(d::LogicalType::INTEGER,d::LogicalType::BIGINT,d::BoundCastInfo(null_cast),1);
    auto a=attr("a",false);Plan leaf=planning_node<c::LocalRelation>(Attrs{a});
    for(auto kind:{Kind::Bin,Kind::Hex}){
        auto expression=encoding(f,kind,a);check(expression->nullable(),"encoding native cast may introduce NULL");
        check(execute_branch(f,project(planning_node<c::IsNull>(expression),leaf),leaf,Rows{{1}})==std::vector<std::string>{"true"},"custom cast NULL remains observable through encoding Task");
    }
}
void collation_and_folding(Fixture &f){
    for(auto kind:{Kind::Bin,Kind::Hex}){
        for(auto collation:{"","nocase"}){
            auto type=*collation?d::LogicalType::VARCHAR_COLLATION(collation):d::LogicalType::VARCHAR;
            auto v=attr("v",true,type);Plan leaf=planning_node<c::LocalRelation>(Attrs{v});auto expression=encoding(f,kind,v);
            std::string input="'Ab'";if(*collation)input+=" COLLATE "+std::string(collation);
            auto expected=f.connection.Query(std::string("SELECT ")+name(kind)+"(v) FROM (VALUES ("+input+"),(NULL)) t(v)");check(!expected->HasError(),"collated SQL encoding fixture");
            check(expression->data_type().EqualsIncludingCollation(expected->GetTypes()[0]),"encoding native result collation matches SQL");
            check(execute_branch(f,project(expression,leaf),leaf,Rows{{d::Value("Ab")},{d::Value(d::LogicalType::VARCHAR)}})==std::vector<std::string>{expected->Collection().GetValue(0,0).ToString(),expected->Collection().GetValue(0,1).ToString()},"encoding collated input preserves native byte semantics");
        }
        auto failing=f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")),d::LogicalType::BIGINT));
        auto branch=planning_node<c::If>(c::Literal::true_literal(),encoding(f,kind,literal(d::Value::BIGINT(28))),encoding(f,kind,failing));
        auto v=attr("v");Plan leaf=planning_node<c::LocalRelation>(Attrs{v});auto original=project(branch,leaf);
        auto fold=make_folding(f);auto optimized=fold->apply(original);
        check(bool(planning_cast<const c::Literal>(value(optimized))),"encoding folds through the source ConstantFolding consumer");
        const std::vector<std::string> expected{kind==Kind::Bin?"11100":"1C"};
        check(execute_branch(f,original,leaf,Rows{{1}})==expected &&
              execute_branch(f,optimized,leaf,Rows{{1}})==expected,
              "encoding folding changed fixed output or evaluated inactive native cast error");
    }
}
void restoration(){
    for(auto kind:{Kind::Bin,Kind::Hex}){
        Expr frozen;{Fixture producer;frozen=encoding(producer,kind,literal(d::Value::BIGINT(-28)));}
        Fixture consumer;
        auto reference=consumer.connection.Query(std::string("SELECT ")+name(kind)+"(-28::BIGINT)");
        reference->Complete();if(reference->HasError())reference->ThrowError();
        check(reference->RowCount()==1 && reference->ColumnCount()==1,"restoration SQL reference cardinality");
        const auto expected=reference->Collection().GetValue(0,0);
        check(consumer.compiler.evaluate_constant(frozen)==expected,"encoding restores after source instance destruction");
        d::DuckDB settings_database(nullptr);
        d::Connection non_ieee(settings_database);
        auto ieee = non_ieee.Query("SET ieee_floating_point_ops=false");
        check(!ieee->HasError(), "configure independent non-IEEE connection");
        lemo::CatalystExpressionCompiler non_ieee_compiler(non_ieee, c::AttributeSeq({}));
        rejects([&] { non_ieee_compiler.evaluate_constant(frozen); }, "binding environment changed");
        const auto rebound = kind == Kind::Bin
                    ? Expr(lemo::bind_native_bin(non_ieee, planning_node<c::Bin>(literal(d::Value::BIGINT(-28)))))
                    : Expr(lemo::bind_native_hex(non_ieee, planning_node<c::Hex>(literal(d::Value::BIGINT(-28)))));
        check(non_ieee_compiler.evaluate_constant(rebound) == expected,
            "result is unchanged after rebinding in the non-IEEE environment");

        d::DuckDB dialect_database(nullptr);
        d::Connection other_dialect(dialect_database);
        auto dialect = other_dialect.Query("SET dialect_compatibility_mode='spark'");
        check(!dialect->HasError(), "configure independent Spark dialect connection");
        lemo::CatalystExpressionCompiler dialect_compiler(other_dialect, c::AttributeSeq({}));
        rejects([&] { dialect_compiler.evaluate_constant(frozen); }, "binding environment changed");
    }
}
} // namespace

TEST(CatalystBinHex, Matrix) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        matrix(f);
    });
    host.close();
}

TEST(CatalystBinHex, Contracts) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        contracts(f);
    });
    host.close();
}

TEST(CatalystBinHex, CustomCast) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        custom_cast();
    });
    host.close();
}

TEST(CatalystBinHex, CollationAndFolding) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        collation_and_folding(f);
    });
    host.close();
}

TEST(CatalystBinHex, Restoration) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        restoration();
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
