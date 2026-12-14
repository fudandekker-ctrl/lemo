#include "gtest_runner.hpp"
#include "lemo/native_planning/catalyst_math.hpp"
#include <cmath>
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
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

};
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




using Kind=c::BinaryMathKind;
e::PlanningBorrow<const c::BinaryMathExpression> raw(Kind kind,Expr left,Expr right){
    switch(kind){
    case Kind::Atan2:return planning_node<c::Atan2>(left,right);
    case Kind::Pow:return planning_node<c::Pow>(left,right);
    case Kind::Hypot:return planning_node<c::Hypot>(left,right);
    case Kind::Logarithm:return planning_node<c::Logarithm>(left,right);
    }
    throw std::invalid_argument("invalid math kind");
}
auto math(Fixture &f,Kind kind,Expr left,Expr right){return lemo::bind_native_binary_math(f.connection,raw(kind,left,right));}
std::string oracle(Kind kind){switch(kind){case Kind::Atan2:return "atan2(a,b)";case Kind::Pow:return "pow(a,b)";case Kind::Hypot:return "hypot(a,b)";case Kind::Logarithm:return "log(a,b)";}throw std::invalid_argument("kind");}
void compare(Fixture &f,Kind kind,const std::string &left_type,const std::string &right_type,const std::vector<std::pair<std::string,std::string>> &inputs){
    std::string values="(VALUES ";for(size_t i=0;i<inputs.size();++i){if(i)values+=',';values+="(CAST("+inputs[i].first+" AS "+left_type+"),CAST("+inputs[i].second+" AS "+right_type+"))";}values+=") t(a,b)";
    auto input=f.connection.Query("SELECT a,b FROM "+values);check(!input->HasError(),"native pair fixture");
    Attrs attrs{attr("a",true,input->GetTypes()[0]),attr("b",true,input->GetTypes()[1])};Plan leaf=planning_node<c::LocalRelation>(attrs);Rows rows;
    for(size_t i=0;i<input->RowCount();++i)rows.push_back({input->Collection().GetValue(0,i),input->Collection().GetValue(1,i)});
    auto expression=math(f,kind,attrs[0],attrs[1]);auto expected=f.connection.Query("SELECT "+oracle(kind)+" FROM "+values);expected->Complete();
    if(expected->HasError()){
        bool failed=false;try{execute_branch(f,project(expression,leaf),leaf,rows);}catch(const d::Exception &error){failed=true;check(d::ErrorData(error).Type()==expected->GetErrorType(),"binary native error class");}check(failed,"binary error retained");
    }else{
        check(expression->data_type().EqualsIncludingCollation(expected->GetTypes()[0]),"binary native type");std::vector<std::string> result;
        for(size_t i=0;i<expected->RowCount();++i)result.push_back(expected->Collection().GetValue(0,i).ToString());
        check(execute_branch(f,project(expression,leaf),leaf,rows)==result,"binary complete Task values/NULL/duplicates");
    }
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"binary empty Task");
}
void matrix(Fixture &f){
    for(bool ieee:{true,false}){
        auto set=f.connection.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!set->HasError(),"binary IEEE setting");
        for(auto kind:{Kind::Atan2,Kind::Pow,Kind::Hypot,Kind::Logarithm}){
            for(auto left:{"INTEGER","FLOAT","DOUBLE","DECIMAL(9,2)"})for(auto right:{"INTEGER","FLOAT","DOUBLE","DECIMAL(9,2)"})
                compare(f,kind,left,right,{{"2","4"},{"NULL","4"},{"2","NULL"},{"NULL","NULL"},{"2","4"}});
            for(const auto &pair:std::vector<std::pair<std::string,std::string>>{{"0","-1"},{"-1","0.5"},{"0.5","0.25"},{"1","2"},{"'-0.0'","'-0.0'"},{"'Infinity'","'NaN'"},{"'NaN'","'Infinity'"},{"'-Infinity'","2"}})
                compare(f,kind,"DOUBLE","DOUBLE",{pair});
        }
    }
    auto set=f.connection.Query("SET ieee_floating_point_ops=true");check(!set->HasError(),"binary reset IEEE");
}
bool null_cast(d::Vector &,d::Vector &result,d::idx_t count,d::CastParameters &){result.Reference(d::Value(d::LogicalType::DOUBLE),d::count_t(count));return true;}
void registered_cast(){
    Fixture f;d::CastFunctionSet::Get(*f.connection.context).RegisterCastFunction(d::LogicalType::INTEGER,d::LogicalType::DOUBLE,d::BoundCastInfo(null_cast),1);
    auto a=attr("a",false),b=attr("b",false,d::LogicalType::DOUBLE);Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    for(auto kind:{Kind::Atan2,Kind::Pow,Kind::Hypot,Kind::Logarithm}){
        auto expression=math(f,kind,a,b);check(expression->nullable(),"registered native cast can introduce NULL from non-null inputs");
        check(execute_branch(f,project(expression,leaf),leaf,Rows{{d::Value::INTEGER(3),d::Value::DOUBLE(4)}})==std::vector<std::string>{d::Value(d::LogicalType::DOUBLE).ToString()},"full Task retains custom cast NULL");
        auto isnull=planning_node<c::IsNull>(expression);check(execute_branch(f,project(isnull,leaf),leaf,Rows{{d::Value::INTEGER(3),d::Value::DOUBLE(4)}})==std::vector<std::string>{"true"},"custom cast NULL remains observable");
    }
}
void precision(Fixture &f){
    for(double x:{1e308,1e-300}){
        auto actual=f.compiler.evaluate_constant(math(f,Kind::Hypot,literal(d::Value::DOUBLE(x)),literal(d::Value::DOUBLE(x)))).GetValue<double>();
        check(std::isfinite(actual)&&actual>x&&actual<2*x,"hypot avoids intermediate square range failure");
    }
    auto naive=f.connection.Query("SELECT sqrt(1e308::DOUBLE*1e308::DOUBLE+1e308::DOUBLE*1e308::DOUBLE),sqrt(1e-300::DOUBLE*1e-300::DOUBLE+1e-300::DOUBLE*1e-300::DOUBLE)");
    check(std::isinf(naive->Collection().GetValue(0,0).GetValue<double>())&&naive->Collection().GetValue(1,0).GetValue<double>()==0,"hypot naive formula counterexamples");
    auto angle=f.compiler.evaluate_constant(math(f,Kind::Atan2,literal(d::Value::DOUBLE(-0.0)),literal(d::Value::DOUBLE(-1)))).GetValue<double>();
    check(angle< -3,"atan2 keeps native negative-zero quadrant");
    auto zero=f.compiler.evaluate_constant(math(f,Kind::Atan2,literal(d::Value::DOUBLE(-0.0)),literal(d::Value::DOUBLE(1)))).GetValue<double>();check(zero==0&&std::signbit(zero),"atan2 native negative zero");
    auto inf=f.connection.Query("SELECT hypot('Infinity'::DOUBLE,'NaN'::DOUBLE)");check(std::isinf(inf->Collection().GetValue(0,0).GetValue<double>()),"hypot infinity dominates NaN");
}
template<class Interface>class Lookalike final:public Interface{
    using Fields=c::PlanningFields<cppgc::Member<const Interface>>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Lookalike<Interface>>;
    static GCArgs prepare(Access &access,e::PlanningBorrow<const Interface> original){return {Fields(std::make_tuple(access.member(original)))};}
    e::PlanningBorrow<const Interface> original()const{auto access=e::CurrentAccess::get();return access.local(fields_.template get<0>());}
public:
    Lookalike(Access &access,GCArgs &&args)noexcept:Interface(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{Interface::Trace(visitor);fields_.Trace(visitor);}
    auto kind()const -> decltype(std::declval<Interface>().kind()) override{return original()->kind();}
    bool natural_log()const{return false;}bool null_intolerant()const{return true;}
    bool result_nullable()const override{return original()->result_nullable();}
    std::vector<c::AnnotatedType> input_types()const override{return original()->input_types();}
    const c::AnnotatedType &result_type()const override{return original()->result_type();}
    const std::string &debug_name()const override{return original()->debug_name();}
    bool deterministic()const override{return original()->deterministic();}bool throwable()const override{return original()->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original()->hash_code();}
private:Fields fields_;
};
d::Value restore_reference(Fixture &fixture,Kind kind) {
    auto result=fixture.connection.Query("SELECT "+oracle(kind)+" FROM (VALUES (2::INTEGER,4::INTEGER)) t(a,b)");
    result->Complete();if(result->HasError())result->ThrowError();
    check(result->RowCount()==1 && result->ColumnCount()==1,"binary math restoration SQL reference cardinality");
    return result->Collection().GetValue(0,0);
}
void contracts(Fixture &f){
    for(auto kind:{Kind::Atan2,Kind::Pow,Kind::Hypot,Kind::Logarithm}){
        auto descriptor=raw(kind,literal(d::Value::DOUBLE(2)),literal(d::Value::DOUBLE(4)));check(!descriptor->resolved(),"binary permanent unbound node");
        descriptor->set_tag_value(c::BinaryMathExpression::FUNC_ALIAS,std::string("display"));auto bound=lemo::bind_native_binary_math(f.connection,descriptor);
        check(bound->pretty_name()=="display"&&bound->resolved()&&bound->foldable()&&bound->null_intolerant(),"bound binary source facts");
        check(bound->nullable()==(kind==Kind::Logarithm),"source binary vs logarithm nullability");
        auto clone=planning_cast<const c::BinaryMathExpression>(bound->clone());check(clone->fast_equals(*bound)&&clone->binding_matches_input(),"binary clone preserves definition");
        auto stale=planning_cast<const c::BinaryMathExpression>(bound->with_new_children({number(2),number(4)}));check(!stale->binding_matches_input(),"binary changed input invalidates definition");
        rejects([&]{lemo::restore_native_binary_math(f.connection,*stale);},"valid native definition provider");
        Expr frozen;{Fixture producer;frozen=math(producer,kind,number(2),number(4));}
        Fixture consumer;check(d::Value::NotDistinctFrom(consumer.compiler.evaluate_constant(frozen),restore_reference(consumer,kind)),"binary restore after producer destruction");
        auto changed=consumer.connection.Query("SET ieee_floating_point_ops=false");check(!changed->HasError(),"changed pair IEEE");rejects([&]{consumer.compiler.evaluate_constant(frozen);},"IEEE binding environment changed");
        auto fresh=math(consumer,kind,number(2),number(4));check(!fresh->fast_equals(*frozen),"pair IEEE identity");
    }
    for(bool ieee:{true,false})for(auto kind:{Kind::Atan2,Kind::Pow,Kind::Hypot,Kind::Logarithm}){
        Expr frozen;{Fixture producer;auto set=producer.connection.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!set->HasError(),"frozen pair IEEE");frozen=math(producer,kind,number(2),number(4));}
        Fixture consumer;auto set=consumer.connection.Query(std::string("SET ieee_floating_point_ops=")+(ieee?"true":"false"));check(!set->HasError(),"restore pair IEEE");
        check(d::Value::NotDistinctFrom(consumer.compiler.evaluate_constant(frozen),restore_reference(consumer,kind)),"both IEEE modes restore after producer destruction");
        auto dialect=consumer.connection.Query("SET dialect_compatibility_mode='spark'");check(!dialect->HasError(),"pair changed dialect");rejects([&]{consumer.compiler.evaluate_constant(frozen);},"binding environment changed");
    }
    auto valid=math(f,Kind::Pow,number(2),number(4));auto fake=planning_node<c::Pow>(number(2),number(4),planning_node<Lookalike<c::NativeBinaryMathDefinition>>(valid->function()));
    check(fake->binding_matches_input(),"lookalike can imitate metadata");rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
    auto v=attr("v",true,d::LogicalType::DOUBLE);Plan pow_leaf=planning_node<c::LocalRelation>(Attrs{v});
    auto expression=math(f,Kind::Pow,planning_node<c::If>(c::Literal::true_literal(),v,literal(d::Value::DOUBLE(1))),number(2));
    check(execute_branch(f,project(expression,pow_leaf),pow_leaf,Rows{{d::Value::DOUBLE(3)}})==std::vector<std::string>{d::Value::DOUBLE(9).ToString()},"binary full child substitutes one native input slot");
    rejects([&]{math(f,Kind::Pow,literal(d::Value("string")),number(2));},"numeric input family");
    auto variable=attr("v",true,d::LogicalType::DOUBLE);Plan leaf=planning_node<c::LocalRelation>(Attrs{variable});auto composite=math(f,Kind::Hypot,planning_node<c::If>(c::Literal::true_literal(),variable,literal(d::Value::DOUBLE(0))),literal(d::Value::DOUBLE(4)));
    check(execute_branch(f,project(composite,leaf),leaf,Rows{{d::Value::DOUBLE(3)}})==std::vector<std::string>{d::Value::DOUBLE(5).ToString()},"binary math full compiled child and typed slot");
}
void leaves(Fixture &f){
    for(auto kind:{c::LeafMathKind::EulerNumber,c::LeafMathKind::Pi}){
        e::PlanningBorrow<const c::LeafMathExpression> descriptor=kind==c::LeafMathKind::Pi?e::PlanningBorrow<const c::LeafMathExpression>(planning_node<c::Pi>()):planning_node<c::EulerNumber>();
        check(!descriptor->resolved()&&!descriptor->nullable(),"permanent leaf non-null metadata");auto bound=lemo::bind_native_leaf_math(f.connection,descriptor);
        check(bound->resolved()&&bound->foldable()&&!bound->nullable()&&bound->data_type()==d::LogicalType::DOUBLE,"leaf native facts");
        auto expected=f.connection.Query(kind==c::LeafMathKind::Pi?"SELECT pi()":"SELECT exp(1::DOUBLE)")->Collection().GetValue(0,0);
        e::PlanningBorrow<const c::LeafMathExpression> fake=kind==c::LeafMathKind::Pi?e::PlanningBorrow<const c::LeafMathExpression>(planning_node<c::Pi>(planning_node<Lookalike<c::NativeLeafMathDefinition>>(bound->function()))):planning_node<c::EulerNumber>(planning_node<Lookalike<c::NativeLeafMathDefinition>>(bound->function()));
        check(fake->binding_matches_input(),"leaf lookalike imitates facts");rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
        check(d::Value::NotDistinctFrom(f.compiler.evaluate_constant(bound),expected),"leaf native value");check(bound->clone()->fast_equals(*bound),"leaf clone identity");
        auto v=attr("v");Plan leaf=planning_node<c::LocalRelation>(Attrs{v});check(execute_branch(f,project(bound,leaf),leaf,Rows{{d::Value::INTEGER(1)},{d::Value(d::LogicalType::INTEGER)}})==std::vector<std::string>{expected.ToString(),expected.ToString()},"leaf constant across nullable input rows");
        Expr frozen;{Fixture producer;frozen=lemo::bind_native_leaf_math(producer.connection,descriptor);}
        Fixture consumer;check(d::Value::NotDistinctFrom(consumer.compiler.evaluate_constant(frozen),expected),"leaf new-instance restore");
    }
    auto natural=lemo::bind_native_binary_math(f.connection,planning_node<c::Logarithm>(literal(d::Value::DOUBLE(2))));
    check(natural->natural_log()&&planning_cast<const c::EulerNumber>(natural->left())&&natural->nullable(),"source single-argument logarithm uses permanent Euler leaf");
    check(d::Value::NotDistinctFrom(f.compiler.evaluate_constant(natural),f.connection.Query("SELECT ln(2::DOUBLE)")->Collection().GetValue(0,0)),"Euler logarithm follows native ln path");
    auto changed=planning_cast<const c::BinaryMathExpression>(natural->with_new_children({literal(d::Value::DOUBLE(2)),natural->right()}));check(!changed->binding_matches_input(),"Euler fast-path identity invalidates when left class changes");
}
} // namespace

TEST(CatalystBinaryMath, Matrix) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        matrix(f);
    });
    host.close();
}

TEST(CatalystBinaryMath, RegisteredCast) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        registered_cast();
    });
    host.close();
}

TEST(CatalystBinaryMath, Precision) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        precision(f);
    });
    host.close();
}

TEST(CatalystBinaryMath, Contracts) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        contracts(f);
    });
    host.close();
}

TEST(CatalystBinaryMath, Leaves) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        leaves(f);
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
