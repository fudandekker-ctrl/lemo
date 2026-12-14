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

bool same_values(const std::vector<d::Value> &actual,const std::vector<d::Value> &expected) {
    if(actual.size()!=expected.size())return false;
    for(size_t i=0;i<expected.size();++i) {
        if(!actual[i].type().EqualsIncludingCollation(expected[i].type())||!d::Value::NotDistinctFrom(actual[i],expected[i]))return false;
        if(!actual[i].IsNull()&&(actual[i].type()==d::LogicalType::FLOAT||actual[i].type()==d::LogicalType::DOUBLE)) {
            const double a=actual[i].GetValue<double>(),b=expected[i].GetValue<double>();
            if(a==0&&b==0&&std::signbit(a)!=std::signbit(b))return false;
        }
    }
    return true;
}

std::vector<d::Value> sql_values(Fixture &f,const std::string &query){
    auto result=f.connection.Query(query);result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1,"round SQL oracle has one column");
    std::vector<d::Value> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i));return values;
}

std::vector<d::Value> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(std::vector<std::pair<Plan,e::SparkPlan::Ptr>>{{leaf,input_plan}});
    auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
    uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<d::Value> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i));return values;
}




enum class Kind { Round, BRound };
auto raw(Kind kind,Expr value,Expr scale,bool ansi=true)->e::PlanningBorrow<const c::RoundBase>{if(kind==Kind::Round)return planning_node<c::Round>(value,scale,ansi);return planning_node<c::BRound>(value,scale,ansi);}
auto round(Fixture &f,Kind kind,Expr value,Expr scale,bool ansi=true){return lemo::bind_native_round(f.connection,raw(kind,value,scale,ansi));}
const char *name(Kind kind){return kind==Kind::Round?"round":"round_even";}
void compare_impl(Fixture &f,Kind kind,const std::string &type,int precision,const std::vector<std::string> &inputs){
    std::string values="(VALUES ";for(size_t i=0;i<inputs.size();++i){if(i)values+=',';values+="(CAST("+inputs[i]+" AS "+type+"))";}values+=") t(v)";
    auto input=f.connection.Query("SELECT v FROM "+values);check(!input->HasError(),"native round input fixture");auto v=attr("v",true,input->GetTypes()[0]);Plan leaf=planning_node<c::LocalRelation>(Attrs{v});Rows rows;
    for(size_t i=0;i<input->RowCount();++i)rows.push_back({input->Collection().GetValue(0,i)});
    auto expected=f.connection.Query(std::string("SELECT ")+name(kind)+"(v,"+std::to_string(precision)+") FROM "+values);expected->Complete();
    e::PlanningBorrow<const c::RoundBase> expression;
    try{expression=round(f,kind,v,number(precision));}catch(const d::Exception &error){check(expected->HasError()&&d::ErrorData(error).Type()==expected->GetErrorType(),"native round overload rejection");return;}
    if(expected->HasError()){
        bool failed=false;try{execute_branch(f,project(expression,leaf),leaf,rows);}catch(const d::Exception &error){failed=true;check(d::ErrorData(error).Type()==expected->GetErrorType(),"native round error class");}check(failed,"round runtime errors retained");
    }else{
        check(expression->data_type().EqualsIncludingCollation(expected->GetTypes()[0]),"round native result type");std::vector<d::Value> result;
        for(size_t i=0;i<expected->RowCount();++i)result.push_back(expected->Collection().GetValue(0,i));
        check(same_values(execute_branch(f,project(expression,leaf),leaf,rows),result),"round full Task values/NULL/duplicates");
    }
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"round empty Task");
}
void compare(Fixture &f,Kind kind,const std::string &type,int precision,const std::vector<std::string> &inputs){
    try{compare_impl(f,kind,type,precision,inputs);}catch(const std::exception &error){throw std::runtime_error(std::string(kind==Kind::Round?"round":"bround")+" "+type+" scale="+std::to_string(precision)+": "+error.what());}
}
void matrix(Fixture &f){
    for(auto kind:{Kind::Round,Kind::BRound}){
        for(auto type:{"TINYINT","SMALLINT","INTEGER","BIGINT","HUGEINT","UTINYINT","USMALLINT","UINTEGER","UBIGINT","UHUGEINT"})
            for(int scale=-6;scale<=6;++scale)compare(f,kind,type,scale,{"25","35","NULL","25"});
        for(auto type:{"FLOAT","DOUBLE","DECIMAL(4,0)","DECIMAL(9,2)","DECIMAL(18,3)","DECIMAL(38,10)"})
            for(int scale=-6;scale<=6;++scale)compare(f,kind,type,scale,{"2.5","-2.5","1.005","NULL","2.5"});
        compare(f,kind,"DECIMAL(4,0)",-1,{"9999","-9999","NULL"});compare(f,kind,"DECIMAL(9,0)",-1,{"999999999","NULL"});
        compare(f,kind,"DECIMAL(18,0)",-1,{"999999999999999999"});compare(f,kind,"DECIMAL(38,0)",-1,{"99999999999999999999999999999999999999"});
        for(int scale:{std::numeric_limits<int32_t>::min(),std::numeric_limits<int32_t>::max()}){
            compare(f,kind,"INTEGER",scale,{"1","NULL"});compare(f,kind,"DOUBLE",scale,{"1.005","'NaN'","'Infinity'","'-Infinity'"});
        }
    }
}
void null_scale(Fixture &f){
    for(auto kind:{Kind::Round,Kind::BRound})for(auto type:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::DOUBLE,d::LogicalType::DECIMAL(4,0)}){
        auto input=attr("v",true,d::LogicalType::VARCHAR);Plan leaf=planning_node<c::LocalRelation>(Attrs{input});
        auto failing=f.compiler.bind_cast(planning_node<c::Cast>(input,type));auto expression=round(f,kind,failing,null());
        const auto expected=sql_values(f,std::string("SELECT ")+name(kind)+"(CAST(0 AS "+type.ToString()+"),NULL::INTEGER)");
        check(same_values(execute_branch(f,project(expression,leaf),leaf,Rows{{d::Value("not-a-number")}}),expected),
            "NULL scale skips failing child and retains independently typed NULL in complete Task");
    }
}
class Lookalike final:public c::NativeRoundDefinition{
    using Fields=c::PlanningFields<cppgc::Member<const c::NativeRoundDefinition>>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Lookalike>;
    static GCArgs prepare(Access &access,e::PlanningBorrow<const c::NativeRoundDefinition> original){return {Fields(std::make_tuple(access.member(original)))};}
    e::PlanningBorrow<const c::NativeRoundDefinition> original()const{auto access=e::CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    Lookalike(Access &access,GCArgs &&args)noexcept:NativeRoundDefinition(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{NativeRoundDefinition::Trace(visitor);fields_.Trace(visitor);}

    c::RoundKind kind()const override{return original()->kind();}bool ansi_enabled()const override{return original()->ansi_enabled();}bool accepts_scale(const c::Expression &e)const override{return original()->accepts_scale(e);}
    std::vector<c::AnnotatedType> input_types()const override{return original()->input_types();}
    const c::AnnotatedType &result_type()const override{return original()->result_type();}const std::string &debug_name()const override{return original()->debug_name();}
    bool deterministic()const override{return original()->deterministic();}bool throwable()const override{return original()->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original()->hash_code();}
private:Fields fields_;
};
void contracts(Fixture &f){
    for(auto kind:{Kind::Round,Kind::BRound}){
        auto descriptor=raw(kind,number(25),number(-1));check(!descriptor->resolved()&&descriptor->nullable()&&descriptor->foldable(),"source RoundBase prebinding metadata");
        auto expression=round(f,kind,number(25),number(-1));check(expression->resolved()&&expression->foldable()&&!expression->null_intolerant(),"source RoundBase identity/nullable/foldable contract");
        check(f.compiler.evaluate_constant(expression)==d::Value::INTEGER(kind==Kind::Round?30:20),"source integer tie example");
        auto numeric=round(f,kind,literal(d::Value::DOUBLE(2.5)),number(0));check(f.compiler.evaluate_constant(numeric)==d::Value::DOUBLE(kind==Kind::Round?3:2),"source floating tie example");
        check(expression->clone()->fast_equals(*expression),"round clone preserves native definition");
        auto stale=planning_cast<const c::RoundBase>(expression->with_new_children({expression->child(),number(0)}));check(!stale->binding_matches_input(),"same-type scale value change invalidates native definition");rejects([&]{lemo::restore_native_round(f.connection,*stale);},"valid native definition provider");
        auto nonfold=attr("precision");auto bad=raw(kind,number(1),nonfold);check(bad->check_input_data_types().message=="NON_FOLDABLE_INPUT","source scale nonfoldable diagnostic");rejects([&]{lemo::bind_native_round(f.connection,bad);},"NON_FOLDABLE_INPUT");
        auto scale=lemo::bind_native_binary_arithmetic(f.connection,planning_node<c::Add>(number(1),number(1)));
        auto composite=round(f,kind,literal(d::Value::DOUBLE(1.005)),scale);auto normalized=planning_cast<const c::RoundBase>(composite->with_new_children({composite->child(),number(2)}));check(normalized->binding_matches_input(),"folded scale literal retains identical cached native scale");
        check(same_values({f.compiler.evaluate_constant(composite),f.compiler.evaluate_constant(normalized)},{d::Value::DOUBLE(1),d::Value::DOUBLE(1)}),"composite and normalized scales match fixed native floating result");
        auto v=attr("v",true,d::LogicalType::DOUBLE);Plan leaf=planning_node<c::LocalRelation>(Attrs{v});auto nested=round(f,kind,planning_node<c::If>(c::Literal::true_literal(),v,literal(d::Value::DOUBLE(0))),number(0));
        check(same_values(execute_branch(f,project(nested,leaf),leaf,Rows{{d::Value::DOUBLE(2.5)}}),{d::Value::DOUBLE(kind==Kind::Round?3:2)}),"round compiles full value child");
        for(bool ansi:{true,false}){
            auto overflow=round(f,kind,literal(d::Value::TINYINT(127)),number(-1),ansi);bool failed=false;try{f.compiler.evaluate_constant(overflow);}catch(const d::Exception &error){failed=true;check(d::ErrorData(error).Type()==d::ExceptionType::OUT_OF_RANGE,"round native overflow class");}check(failed,"native rounding overflow does not use Spark legacy wrap");
        }
    }
}
int scale_evaluations=0;
bool counting_scale_cast(d::Vector &,d::Vector &result,d::idx_t count,d::CastParameters &){++scale_evaluations;result.Reference(d::Value::SMALLINT(2),d::count_t(count));return true;}
void cached_scale(){
    Fixture f;d::CastFunctionSet::Get(*f.connection.context).RegisterCastFunction(d::LogicalType::INTEGER,d::LogicalType::SMALLINT,d::BoundCastInfo(counting_scale_cast));
    auto narrow=f.compiler.bind_cast(planning_node<c::Cast>(number(2),d::LogicalType::SMALLINT));auto scale=f.compiler.bind_cast(planning_node<c::Cast>(narrow,d::LogicalType::INTEGER));
    auto value=attr("v",true,d::LogicalType::DOUBLE);Plan leaf=planning_node<c::LocalRelation>(Attrs{value});scale_evaluations=0;
    auto expression=round(f,Kind::Round,value,scale);check(scale_evaluations==1,"round binds cached scale through native evaluator once");
    check(same_values(execute_branch(f,project(expression,leaf),leaf,Rows{{d::Value::DOUBLE(1.005)},{d::Value::DOUBLE(2.555)}}),
        sql_values(f,"SELECT round(v,2) FROM (VALUES (1.005::DOUBLE),(2.555::DOUBLE)) t(v)")),"cached scale first Task matches independent SQL");
    check(same_values(execute_branch(f,project(expression,leaf),leaf,Rows{{d::Value::DOUBLE(3.555)}}),
        sql_values(f,"SELECT round(3.555::DOUBLE,2)")),"cached scale repeated Task matches independent SQL");
    check(scale_evaluations==1,"round Task restoration and repeated compilation do not evaluate cached scale again");
}
void native_precision_state(Fixture &f){
    for(auto name:{"round","round_even","trunc"}){
        d::vector<d::unique_ptr<d::Expression>> args;auto value=f.connection.Query("SELECT 9999::DECIMAL(4,0)")->Collection().GetValue(0,0);
        args.push_back(d::make_uniq<d::BoundConstantExpression>(value));args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(-1)));
        auto expression=lemo::bind_native_scalar(f.connection,"main",name,std::move(args));const auto expected=sql_values(f,std::string("SELECT ")+name+"(9999::DECIMAL(4,0),-1)");
        check(same_values({lemo::evaluate_native_constant(f.connection,*expression)},expected),"native precision before serialization matches SQL type/value");
        for(int pass=0;pass<3;++pass){auto snapshot=lemo::snapshot_native_expression(f.connection,*expression);expression=lemo::restore_native_expression(f.connection,snapshot);check(same_values({lemo::evaluate_native_constant(f.connection,*expression)},expected),"native Decimal precision matches independent SQL through repeated round/trunc serialization");}
    }
}
void metadata_and_folding(Fixture &f){
    c::Origin origin;origin.line=11;origin.start_index=0;origin.stop_index=4;origin.sql_text=std::make_shared<const std::u16string>(u"round");
    auto descriptor=c::CurrentOrigin::with_origin(origin,[&]{return planning_node<c::Round>(number(25),number(-1));});
    const c::TreeNodeTag<std::string> tag{"round-test"};descriptor->set_tag_value(tag,std::string("kept"));auto bound=lemo::bind_native_round(f.connection,descriptor);
    check(bound->origin().line==origin.line&&bound->get_tag_value(tag)==std::optional<std::string>{"kept"}&&bound->get_context_or_null()==descriptor->get_context_or_null(),"round binding retains Origin/tags/query context");
    check(bound->get_context_or_null()&&bound->clone()->fast_equals(*bound),"source ANSI context and clone");
    auto legacy=round(f,Kind::Round,number(25),number(-1),false);check(!legacy->get_context_or_null()&&!legacy->fast_equals(*bound),"ANSI captured identity/context independent of native checked arithmetic");
    auto fake=planning_node<c::Round>(bound->child(),bound->scale(),true,planning_node<Lookalike>(bound->function()));check(fake->binding_matches_input(),"round lookalike can imitate metadata");rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
    auto wrong=planning_node<c::BRound>(bound->child(),bound->scale(),true,bound->function());check(!wrong->binding_matches_input(),"Round definition cannot be installed on BRound");
    auto wrong_ansi=planning_node<c::Round>(bound->child(),bound->scale(),false,bound->function());check(!wrong_ansi->binding_matches_input(),"round definition cannot cross ANSI identity");
    auto variable=attr("v",true,d::LogicalType::DOUBLE);Plan leaf=planning_node<c::LocalRelation>(Attrs{variable});
    auto scale=lemo::bind_native_binary_arithmetic(f.connection,planning_node<c::Add>(number(1),number(1)));auto expression=round(f,Kind::Round,variable,scale);
    auto fold=make_folding(f);auto original=project(expression,leaf);auto optimized=fold->apply(original);
    auto after=planning_cast<const c::RoundBase>(value(optimized));check(after&&after->binding_matches_input()&&planning_cast<const c::Literal>(after->scale()),"ConstantFolding keeps cached scale signature after literal replacement");
    check(same_values(execute_branch(f,original,leaf,Rows{{d::Value::DOUBLE(1.005)}}),{d::Value::DOUBLE(1)})&&
        same_values(execute_branch(f,optimized,leaf,Rows{{d::Value::DOUBLE(1.005)}}),{d::Value::DOUBLE(1)}),"scale fold matches fixed complete Task result");
    check(f.compiler.evaluate_constant(round(f,Kind::Round,literal(d::Value::DOUBLE(1.005)),number(2)))==d::Value::DOUBLE(1),"native floating round retains binary scaling result instead of JVM BigDecimal rounding");
    for(auto function:{"round","round_even"}){auto result=f.connection.Query(std::string("SELECT ")+function+"(12.34::DECIMAL(4,2),NULL::INTEGER)");check(!result->HasError()&&result->Collection().GetValue(0,0).IsNull()&&result->GetTypes()[0]==d::LogicalType::DECIMAL(4,0),"native NULL precision has a complete Decimal type");}
}
void restoration(){
    for(auto kind:{Kind::Round,Kind::BRound})for(auto type:{"DOUBLE","DECIMAL(4,0)","DECIMAL(9,0)","DECIMAL(18,3)"}){
        Expr frozen;d::Value expected;d::Value value;{Fixture producer;value=producer.connection.Query(std::string("SELECT CAST(9999 AS ")+type+")")->Collection().GetValue(0,0);frozen=round(producer,kind,literal(value),number(-1));expected=sql_values(producer,std::string("SELECT ")+name(kind)+"(CAST(9999 AS "+type+"),-1)")[0];}
        Fixture consumer;check(same_values({consumer.compiler.evaluate_constant(frozen)},{expected}),"round restores after producer destruction including Decimal carry width");
        d::DuckDB settings_database(nullptr);
        d::Connection non_ieee(settings_database);
        auto ieee = non_ieee.Query("SET ieee_floating_point_ops=false");
        check(!ieee->HasError(), "configure independent non-IEEE connection");
        lemo::CatalystExpressionCompiler non_ieee_compiler(non_ieee, c::AttributeSeq({}));
        rejects([&] { non_ieee_compiler.evaluate_constant(frozen); }, "binding environment changed");
        const auto rebound = lemo::bind_native_round(non_ieee, raw(kind, literal(value), number(-1)));
        check(same_values({non_ieee_compiler.evaluate_constant(rebound)},{expected}),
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

TEST(CatalystRound, Matrix) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        matrix(f);
    });
    host.close();
}

TEST(CatalystRound, NullScale) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        null_scale(f);
    });
    host.close();
}

TEST(CatalystRound, Contracts) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        contracts(f);
    });
    host.close();
}

TEST(CatalystRound, CachedScale) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        cached_scale();
    });
    host.close();
}

TEST(CatalystRound, NativePrecisionState) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        native_precision_state(f);
    });
    host.close();
}

TEST(CatalystRound, MetadataAndFolding) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        metadata_and_folding(f);
    });
    host.close();
}

TEST(CatalystRound, Restoration) {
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
