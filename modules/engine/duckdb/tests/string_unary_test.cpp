#include "gtest_runner.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/native_planning/scalar_selection.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include <duckdb/function/cast/cast_function_set.hpp>
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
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
template<class F>void rejects(F action,const char *message, int line = __builtin_LINE()){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected StringUnary rejection at line " + std::to_string(line) + ": " + message);}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    explicit Fixture(const char *mode = nullptr) : lease(configure(database, mode)) {}
    static lemo::NativePlanningConnection configure(d::DuckDB &database, const char *mode) {
        auto connection = std::make_unique<d::Connection>(database);
        if (mode) {
            auto result = connection->Query(std::string("SET SESSION dialect_compatibility_mode='") + mode + "'");
            if (result->HasError()) result->ThrowError();
        }
        return lemo::NativePlanningConnection::create(std::move(connection));
    }
    d::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease;
    d::Connection &connection=*lease.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
auto folding(Fixture &fixture){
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
    f.connection.context->RunFunctionInTransaction([&]{
        d::MemoryStream stream;d::BinarySerializer::Serialize(*native,stream);stream.Rewind();
        d::bound_parameter_map_t parameters;native=d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream,*f.connection.context,parameters);native->ResolveOperatorTypes();
    });
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}




using Kind=c::StringUnaryKind;
Expr raw(Kind kind,Expr child){switch(kind){case Kind::Length:return planning_node<c::Length>(child);case Kind::BitLength:return planning_node<c::BitLength>(child);case Kind::OctetLength:return planning_node<c::OctetLength>(child);case Kind::Ascii:return planning_node<c::Ascii>(child);case Kind::Chr:return planning_node<c::Chr>(child);}throw std::invalid_argument("kind");}
Expr bind_expression(Fixture &f,Kind kind,Expr child){auto node=raw(kind,child);switch(kind){
case Kind::Length:return lemo::bind_native_string_unary(f.connection,planning_cast<const c::Length>(node));
case Kind::BitLength:return lemo::bind_native_string_unary(f.connection,planning_cast<const c::BitLength>(node));
case Kind::OctetLength:return lemo::bind_native_string_unary(f.connection,planning_cast<const c::OctetLength>(node));
case Kind::Ascii:return lemo::bind_native_string_unary(f.connection,planning_cast<const c::Ascii>(node));
case Kind::Chr:return lemo::bind_native_string_unary(f.connection,planning_cast<const c::Chr>(node));
}throw std::invalid_argument("kind");}
const char *sql_function(Kind kind,const d::LogicalType &type){switch(kind){case Kind::Length:return type.id()==d::LogicalTypeId::BLOB?"octet_length":"length";case Kind::BitLength:return "bit_length";case Kind::OctetLength:return type.id()==d::LogicalTypeId::VARCHAR?"strlen":"octet_length";case Kind::Ascii:return "ascii";case Kind::Chr:return "chr";}throw std::invalid_argument("kind");}
void compare(Fixture &f,Kind kind,const std::string &source){
    auto input=f.connection.Query("SELECT v FROM "+source);check(!input->HasError(),"string unary input fixture");
    auto a=attr("v",true,input->GetTypes()[0]);Plan leaf=planning_node<c::LocalRelation>(Attrs{a});Rows rows;for(size_t i=0;i<input->RowCount();++i)rows.push_back({input->Collection().GetValue(0,i)});
    auto expression=bind_expression(f,kind,a);auto expected=f.connection.Query(std::string("SELECT ")+sql_function(kind,a->data_type())+"(v) FROM "+source);expected->Complete();check(!expected->HasError(),"string unary SQL oracle");
    check(expression->data_type().EqualsIncludingCollation(expected->GetTypes()[0]),"native string unary result type");std::vector<std::string> values;for(size_t i=0;i<expected->RowCount();++i)values.push_back(expected->Collection().GetValue(0,i).ToString());
    check(execute_branch(f,project(expression,leaf),leaf,rows)==values,"string unary full serialized Task values/NULL/duplicates");
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"string unary empty Task");
}
void matrix(Fixture &f){
    for(auto kind:{Kind::Length,Kind::BitLength,Kind::OctetLength,Kind::Ascii})for(auto collation:{"","nocase","noaccent","nocase.noaccent"}){
        auto operand=[&](const std::string &v){return "CAST("+v+" AS VARCHAR)"+(*collation?" COLLATE "+std::string(collation):"");};
        std::string source="(VALUES ";bool first=true;for(auto v:{"''","'Spark SQL '","'a花花c'","'é'","'é'","'🦆'","'¥'","'®'","'©'","'A'||chr(0)||'B'","repeat('abc',10000)","NULL","'Spark SQL '"}){if(!first)source+=',';first=false;source+='('+operand(v)+')';}source+=") t(v)";compare(f,kind,source);
    }
    for(auto kind:{Kind::Length,Kind::BitLength,Kind::OctetLength})compare(f,kind,"(VALUES (from_hex('')),(from_hex('00010200FF')),(from_hex('FF80C0')),(CAST(NULL AS BLOB)),(from_hex('00010200FF'))) t(v)");
    compare(f,Kind::Chr,"(VALUES (0::INTEGER),(65),(149),(256),(353),(937),(128512),(1114111),(NULL),(65)) t(v)");
    for(auto type:{"TINYINT","SMALLINT"})compare(f,Kind::Chr,"(VALUES (CAST(65 AS "+std::string(type)+")),(CAST(NULL AS "+type+"))) t(v)");
}
void source_examples(Fixture &f){
    auto check_value=[&](Kind kind,d::Value input,d::Value expected){auto expression=bind_expression(f,kind,literal(std::move(input)));check(f.compiler.evaluate_constant(expression)==expected,"pinned source example with native result type");};
    check_value(Kind::Length,d::Value("a花花c"),d::Value::BIGINT(4));check_value(Kind::OctetLength,d::Value("a花花c"),d::Value::BIGINT(8));check_value(Kind::BitLength,d::Value("a花花c"),d::Value::BIGINT(64));
    auto blob=d::Value::BLOB(std::string("\x01\x02\x03\x01\x02",5));
    check_value(Kind::Length,blob,d::Value::BIGINT(5));check_value(Kind::OctetLength,blob,d::Value::BIGINT(5));check_value(Kind::BitLength,blob,d::Value::BIGINT(40));
    for(auto pair:std::vector<std::pair<std::string,int>>{{"¥",165},{"®",174},{"©",169},{"",0},{"Ω",937}})check_value(Kind::Ascii,d::Value(pair.first),d::Value::INTEGER(pair.second));
    check_value(Kind::Chr,d::Value::INTEGER(353),d::Value("š"));check_value(Kind::Chr,d::Value::INTEGER(256),d::Value("Ā"));check_value(Kind::Chr,d::Value::INTEGER(937),d::Value("Ω"));
    check_value(Kind::Chr,d::Value::INTEGER(0),d::Value(std::string(1,'\0')));
    for(int code:{-9,55296,1114112}){
        auto expression=bind_expression(f,Kind::Chr,number(code));check(expression->throwable(),"native Chr is fallible");rejects([&]{f.compiler.evaluate_constant(expression);},"Invalid UTF8 Codepoint");
        auto sql=f.connection.Query("SELECT chr("+std::to_string(code)+")");check(sql->HasError(),"native SQL rejects invalid Unicode codepoint");
        auto a=attr("v",false);Plan leaf=planning_node<c::LocalRelation>(Attrs{a});rejects([&]{execute_branch(f,project(bind_expression(f,Kind::Chr,a),leaf),leaf,Rows{{d::Value::INTEGER(code)}});},"Invalid UTF8 Codepoint");
    }
}
class Lookalike final:public c::NativeStringUnaryDefinition{
    using Fields=c::PlanningFields<cppgc::Member<const c::NativeStringUnaryDefinition>>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Lookalike>;
    static GCArgs prepare(Access &access,e::PlanningBorrow<const c::NativeStringUnaryDefinition> original){return {Fields(std::make_tuple(access.member(original)))};}
    e::PlanningBorrow<const c::NativeStringUnaryDefinition> original()const{auto access=e::CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    Lookalike(Access &access,GCArgs &&args)noexcept:NativeStringUnaryDefinition(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{NativeStringUnaryDefinition::Trace(visitor);fields_.Trace(visitor);}
    Kind kind()const override{return original()->kind();}bool null_intolerant()const override{return original()->null_intolerant();}bool result_nullable()const override{return original()->result_nullable();}
    std::vector<c::AnnotatedType> input_types()const override{return original()->input_types();}const c::AnnotatedType &result_type()const override{return original()->result_type();}const std::string &debug_name()const override{return original()->debug_name();}
    bool deterministic()const override{return original()->deterministic();}bool throwable()const override{return original()->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original()->hash_code();}
private:Fields fields_;
};
d::Value sample_result(Kind kind){
    switch(kind){
    case Kind::Length:return d::Value::BIGINT(3);
    case Kind::BitLength:return d::Value::BIGINT(24);
    case Kind::OctetLength:return d::Value::BIGINT(3);
    case Kind::Ascii:return d::Value::INTEGER(97);
    case Kind::Chr:return d::Value("A");
    }
    throw std::invalid_argument("invalid sample kind");
}
void contracts(Fixture &f){
    for(auto kind:{Kind::Length,Kind::BitLength,Kind::OctetLength,Kind::Ascii,Kind::Chr}){
        Expr input=kind==Kind::Chr?number(65):literal(d::Value("abc"));auto descriptor=raw(kind,input);check(!descriptor->resolved(),"raw source node unresolved before native binding");
        auto expression=bind_expression(f,kind,input);check(expression->resolved()&&expression->foldable()&&expression->null_intolerant()&&!expression->nullable(),"direct native string unary facts");check(expression->clone()->fast_equals(*expression),"string unary clone keeps native signature");
        auto changed=expression->with_new_children({literal(d::Value::BLOB("x"))});check(!changed->resolved(),"changed input domain invalidates binding");
        c::Origin origin;origin.line=23;auto source=c::CurrentOrigin::with_origin(origin,[&]{return raw(kind,input);});const c::TreeNodeTag<std::string> tag{"string-unary"};source->set_tag_value(tag,std::string("kept"));
        Expr bound;
        switch(kind){
case Kind::Length:bound=lemo::bind_native_string_unary(f.connection,planning_cast<const c::Length>(source));break;
case Kind::BitLength:bound=lemo::bind_native_string_unary(f.connection,planning_cast<const c::BitLength>(source));break;
case Kind::OctetLength:bound=lemo::bind_native_string_unary(f.connection,planning_cast<const c::OctetLength>(source));break;
case Kind::Ascii:bound=lemo::bind_native_string_unary(f.connection,planning_cast<const c::Ascii>(source));break;
case Kind::Chr:bound=lemo::bind_native_string_unary(f.connection,planning_cast<const c::Chr>(source));break;
        }
        check(bound->origin().line==23&&bound->get_tag_value(tag)==std::optional<std::string>{"kept"},"native string unary binding preserves Origin/tag");
        auto a=attr("v",true,kind==Kind::Chr?d::LogicalType::INTEGER:d::LogicalType::VARCHAR);Plan leaf=planning_node<c::LocalRelation>(Attrs{a});auto nested=bind_expression(f,kind,planning_node<c::If>(c::Literal::true_literal(),a,input));
        auto expected=sample_result(kind).ToString();check(execute_branch(f,project(nested,leaf),leaf,Rows{{kind==Kind::Chr?d::Value::INTEGER(65):d::Value("abc")}})==std::vector<std::string>{expected},"string unary compiles full child expression");
        auto fail=f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")),d::LogicalType::INTEGER));Expr inactive_input=kind==Kind::Chr?fail:f.compiler.bind_cast(planning_node<c::Cast>(fail,d::LogicalType::VARCHAR));
        auto branch=planning_node<c::If>(c::Literal::true_literal(),expression,bind_expression(f,kind,inactive_input));auto original=project(branch,leaf);auto fold=folding(f);auto optimized=fold->apply(original);
        check(bool(planning_cast<const c::Literal>(value(optimized))),"source ConstantFolding consumes native unary string expression");check(execute_branch(f,original,leaf,Rows{{kind==Kind::Chr?d::Value::INTEGER(65):d::Value("abc")}})==std::vector<std::string>{expected}&&
            execute_branch(f,optimized,leaf,Rows{{kind==Kind::Chr?d::Value::INTEGER(65):d::Value("abc")}})==std::vector<std::string>{expected},
            "string unary folding matches fixed result and skips unselected error");
    }
    auto length=planning_cast<const c::Length>(bind_expression(f,Kind::Length,literal(d::Value("abc"))));auto fake=planning_node<c::Length>(length->child(),planning_node<Lookalike>(length->function()));check(fake->resolved(),"fake unary provider can copy type facts");rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
    auto wrong=planning_node<c::BitLength>(length->child(),length->function());check(!wrong->resolved(),"independent source node kinds cannot share binding");
    for(auto kind:{Kind::Length,Kind::BitLength,Kind::OctetLength,Kind::Ascii}){
        rejects([&]{bind_expression(f,kind,number(1));},"UNEXPECTED_INPUT_TYPE");rejects([&]{bind_expression(f,kind,literal(d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1)})));},"UNEXPECTED_INPUT_TYPE");
    }
    rejects([&]{bind_expression(f,Kind::Ascii,literal(d::Value::BLOB("x")));},"UNEXPECTED_INPUT_TYPE");rejects([&]{bind_expression(f,Kind::Chr,literal(d::Value::DOUBLE(65)));},"UNEXPECTED_INPUT_TYPE");
    rejects([&]{bind_expression(f,Kind::Chr,literal(d::Value::BIGINT(65)));},"No function matches");
    auto chr=bind_expression(f,Kind::Chr,number(65));check(dynamic_cast<const c::DefaultStringProducingExpression *>(chr.operator->())!=nullptr,"Chr preserves source string-producing trait");
}
bool null_cast(d::Vector &,d::Vector &result,d::idx_t count,d::CastParameters &){result.Reference(d::Value(result.GetType()),d::count_t(count));return true;}
void custom_cast(){
    Fixture f;d::CastFunctionSet::Get(*f.connection.context).RegisterCastFunction(d::LogicalType::SMALLINT,d::LogicalType::INTEGER,d::BoundCastInfo(null_cast),1);
    auto a=attr("v",false,d::LogicalType::SMALLINT);Plan leaf=planning_node<c::LocalRelation>(Attrs{a});auto expression=bind_expression(f,Kind::Chr,a);
    check(expression->nullable(),"native implicit cast can introduce NULL into Chr");
    check(execute_branch(f,project(planning_node<c::IsNull>(expression),leaf),leaf,Rows{{d::Value::SMALLINT(65)}})==std::vector<std::string>{"true"},"native cast NULL remains observable through complete string Task");
}
void restoration(){
    for(auto kind:{Kind::Length,Kind::BitLength,Kind::OctetLength,Kind::Ascii,Kind::Chr}){
        Expr frozen;{Fixture producer;frozen=bind_expression(producer,kind,kind==Kind::Chr?number(937):literal(d::Value("a花花c")));}
        Fixture consumer;auto expected=consumer.connection.Query(std::string("SELECT ")+sql_function(kind,kind==Kind::Chr?d::LogicalType::INTEGER:d::LogicalType::VARCHAR)+(kind==Kind::Chr?"(937)":"('a花花c')"));check(!expected->HasError(),"new instance native string unary oracle");
        check(consumer.compiler.evaluate_constant(frozen)==expected->Collection().GetValue(0,0),"string unary restores and executes after producer destruction");
        auto a=attr("v");Plan leaf=planning_node<c::LocalRelation>(Attrs{a});check(execute_branch(consumer,project(frozen,leaf),leaf,Rows{{1}})==std::vector<std::string>{expected->Collection().GetValue(0,0).ToString()},"new instance complete string unary Task plan restoration");
        d::DuckDB collated_database(nullptr);
        d::Connection collated(collated_database);
        auto set = collated.Query("SET default_collation='nocase'");
        check(!set->HasError(), "configure independent collation environment");
        rejects([&] { lemo::CatalystExpressionCompiler(collated, c::AttributeSeq({})).evaluate_constant(frozen); }, "default collation environment changed");
        d::DuckDB dialect_database(nullptr);
        d::Connection other_dialect(dialect_database);
        set = other_dialect.Query("SET dialect_compatibility_mode='spark'");
        check(!set->HasError(), "configure independent dialect");
        rejects([&] { lemo::CatalystExpressionCompiler(other_dialect, c::AttributeSeq({})).evaluate_constant(frozen); }, "binding environment changed");
    }
}
} // namespace

TEST(CatalystStringUnary, Matrix) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        matrix(f);
    });
    host.close();
}

TEST(CatalystStringUnary, LocalCompositionsPreserveSemanticArguments) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        for (const auto *mode : {"NONE", "SPARK"}) {
            Fixture f(mode);
            const auto bytes = literal(d::Value::BLOB_RAW(std::string(60, '\0')));
            for (bool chunk : {false, true}) {
                const auto encoded = planning_node<c::Base64Encode>(bytes, chunk);
                auto expected = std::string(80, 'A');
                if (chunk) expected.insert(76, "\r\n");
                EXPECT_EQ(f.compiler.evaluate_constant(encoded).ToString(), expected);
            }
            const auto fields = literal(d::Value("ab,c,ab"));
            const auto position = [&](const char *word) {
                return f.compiler.evaluate_constant(planning_node<c::FindInSet>(literal(d::Value(word)), fields));
            };
            EXPECT_EQ(position("ab"), d::Value::INTEGER(1));
            EXPECT_EQ(position("a"), d::Value::INTEGER(0));
            const auto last = planning_node<c::LastDay>(literal(d::Value::DATE(2024, 2, 1)));
            EXPECT_EQ(f.compiler.evaluate_constant(last), d::Value::DATE(2024, 2, 29));
        }
    });
    host.close();
}

TEST(CatalystStringUnary, LengthSelectsByInputInBothDialects) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        for (const auto *mode : {"NONE", "SPARK"}) {
            Fixture f(mode);
            for (const auto &value : {d::Value("花"), d::Value::BLOB_RAW(std::string_view("abc"))}) {
                const auto length = planning_cast<const c::Length>(bind_expression(f, Kind::Length, literal(value)));
                const auto bytes = planning_cast<const c::OctetLength>(bind_expression(f, Kind::OctetLength, literal(value)));
                const auto chars_choice = lemo::native_scalar_selection(*length->function());
                const auto bytes_choice = lemo::native_scalar_selection(*bytes->function());
                ASSERT_TRUE(chars_choice && bytes_choice);
                EXPECT_EQ(chars_choice->logical_name, "LENGTH");
                EXPECT_EQ(bytes_choice->logical_name, "OCTET_LENGTH");
                EXPECT_EQ(chars_choice->native_name, std::string("main.") + sql_function(Kind::Length, value.type()));
                EXPECT_EQ(bytes_choice->native_name, std::string("main.") + sql_function(Kind::OctetLength, value.type()));
                EXPECT_EQ(f.compiler.evaluate_constant(length), d::Value::BIGINT(value.type() == d::LogicalType::VARCHAR ? 1 : 3));
                EXPECT_EQ(f.compiler.evaluate_constant(bytes), d::Value::BIGINT(3));
            }
        }
    });
    host.close();
}

TEST(CatalystStringUnary, PostgresLengthRestoresTheSelectedEntryOnAnIndependentConnection) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        d::DuckDB database(nullptr);
        d::Connection pg(database), recovered(database), plain(database);
        lemo::configure_binding_dialect(pg, lemo::SqlDialect::Postgres);
        lemo::freeze_native_binding_environment(pg);
        lemo::adopt_native_binding_environment(recovered, lemo::capture_native_binding_environment(pg));
        const auto source = planning_node<c::Length>(literal(d::Value("花")));
        const auto length = lemo::bind_native_string_unary(pg, source);
        const auto selected = lemo::native_scalar_selection(*length->function());
        ASSERT_TRUE(selected);
        EXPECT_EQ(selected->native_name, "main.char_length");
        auto restored = lemo::restore_native_string_unary(recovered, *length);
        const auto *call = dynamic_cast<const d::BoundFunctionExpression *>(restored.get());
        ASSERT_NE(call, nullptr);
        EXPECT_EQ(call->Function().GetName().GetIdentifierName(), "char_length");
        EXPECT_THROW(lemo::restore_native_string_unary(plain, *length), std::invalid_argument);
        const auto ordinary = lemo::bind_native_string_unary(plain, source);
        EXPECT_FALSE(ordinary->function()->equals(*length->function()));
        EXPECT_THROW(lemo::restore_native_string_unary(pg, *ordinary), std::invalid_argument);
    });
    host.close();
}

TEST(CatalystStringUnary, SourceExamples) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        source_examples(f);
    });
    host.close();
}

TEST(CatalystStringUnary, Contracts) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        contracts(f);
    });
    host.close();
}

TEST(CatalystStringUnary, CustomCast) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        custom_cast();
    });
    host.close();
}

TEST(CatalystStringUnary, Restoration) {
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
