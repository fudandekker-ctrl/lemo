#include "gtest_runner.hpp"
#include "lemo/native_planning/catalyst_string_predicate.hpp"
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
template<class F>void rejects(F action,const char *message, int line = __builtin_LINE()){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected StringPredicate rejection at line " + std::to_string(line) + ": " + message);}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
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




using Kind=c::StringPredicateKind;
auto raw(Kind kind,Expr left,Expr right)->e::PlanningBorrow<const c::StringPredicate>{switch(kind){case Kind::Contains:return planning_node<c::Contains>(left,right);case Kind::StartsWith:return planning_node<c::StartsWith>(left,right);case Kind::EndsWith:return planning_node<c::EndsWith>(left,right);}throw std::invalid_argument("kind");}
const char *name(Kind kind){switch(kind){case Kind::Contains:return "contains";case Kind::StartsWith:return "starts_with";case Kind::EndsWith:return "ends_with";}throw std::invalid_argument("kind");}
auto predicate(Fixture &f,Kind kind,Expr left,Expr right){return lemo::bind_native_string_predicate(f.connection,raw(kind,left,right));}
void compare_impl(Fixture &f,Kind kind,const std::string &collation,const std::vector<std::pair<std::string,std::string>> &inputs){
    std::string values="(VALUES ";auto operand=[&](const std::string &input){return "CAST("+input+" AS VARCHAR)"+(collation.empty()?"":" COLLATE "+collation);};
    for(size_t i=0;i<inputs.size();++i){if(i)values+=',';values+='('+operand(inputs[i].first)+','+operand(inputs[i].second)+')';}values+=") t(a,b)";
    auto input=f.connection.Query("SELECT a,b FROM "+values);check(!input->HasError(),"string predicate input fixture");Attrs attrs{attr("a",true,input->GetTypes()[0]),attr("b",true,input->GetTypes()[1])};Plan leaf=planning_node<c::LocalRelation>(attrs);Rows rows;
    for(size_t i=0;i<input->RowCount();++i)rows.push_back({input->Collection().GetValue(0,i),input->Collection().GetValue(1,i)});
    auto expression=predicate(f,kind,attrs[0],attrs[1]);auto expected=f.connection.Query(std::string("SELECT ")+name(kind)+"(a,b) FROM "+values);expected->Complete();check(!expected->HasError(),"native predicate SQL oracle");std::vector<std::string> result;
    for(size_t i=0;i<expected->RowCount();++i)result.push_back(expected->Collection().GetValue(0,i).ToString());
    check(execute_branch(f,project(expression,leaf),leaf,rows)==result,"StringPredicate full Task values/NULL/duplicates/collation");
    check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"StringPredicate empty Task");
}
void compare(Fixture &f,Kind kind,const std::string &collation,const std::vector<std::pair<std::string,std::string>> &inputs){
    try{compare_impl(f,kind,collation,inputs);}catch(const std::exception &error){throw std::runtime_error(std::string(name(kind))+" collation="+collation+": "+error.what());}
}
void native_collation_restore(Fixture &f){
    for(auto kind:{Kind::Contains,Kind::StartsWith,Kind::EndsWith})for(auto collation:{"nocase","noaccent","nocase.noaccent"}){
        d::vector<d::unique_ptr<d::Expression>> args;for(size_t i=0;i<2;++i)args.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR_COLLATION(collation),i));
        auto native=lemo::bind_native_scalar(f.connection,"main",name(kind),std::move(args));const auto original=native->ToString();
        for(int pass=0;pass<3;++pass){
            auto snapshot=lemo::snapshot_native_expression(f.connection,*native);native=lemo::restore_native_expression(f.connection,snapshot);
            check(original==native->ToString(),("native collation tree changed: "+original+" -> "+native->ToString()).c_str());
        }
    }
}
void matrix(Fixture &f){
    for(auto kind:{Kind::Contains,Kind::StartsWith,Kind::EndsWith})for(auto collation:{"","nocase","noaccent","nocase.noaccent"}){
        compare(f,kind,collation,{{"'Spark SQL'","'Spark'"},{"'Spark SQL'","'SQL'"},{"'ABC'","'bc'"},{"'ABC'","'ab'"},{"'école'","'ECO'"},{"'三重的'","'重'"},{"''","''"},{"'abc'","''"},{"''","'x'"},{"'a'","'longer'"},{"NULL","'a'"},{"'a'","NULL"},{"NULL","NULL"},{"'a'||chr(0)||'bc'","chr(0)||'b'"},{"repeat('abc',1000)","'abc'"},{"'Spark SQL'","'SQL'"}});
    }
}
class Lookalike final:public c::NativeStringPredicateDefinition{
    using Fields=c::PlanningFields<cppgc::Member<const c::NativeStringPredicateDefinition>>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Lookalike>;
    static GCArgs prepare(Access &access,e::PlanningBorrow<const c::NativeStringPredicateDefinition> original){return {Fields(std::make_tuple(access.member(original)))};}
    e::PlanningBorrow<const c::NativeStringPredicateDefinition> original()const{auto access=e::CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    Lookalike(Access &access,GCArgs &&args)noexcept:NativeStringPredicateDefinition(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{NativeStringPredicateDefinition::Trace(visitor);fields_.Trace(visitor);}
    Kind kind()const override{return original()->kind();}bool null_intolerant()const override{return original()->null_intolerant();}bool result_nullable()const override{return original()->result_nullable();}
    std::vector<c::AnnotatedType> input_types()const override{return original()->input_types();}const c::AnnotatedType &result_type()const override{return original()->result_type();}const std::string &debug_name()const override{return original()->debug_name();}
    bool deterministic()const override{return original()->deterministic();}bool throwable()const override{return original()->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original()->hash_code();}
private:Fields fields_;
};
void contracts(Fixture &f){
    for(auto kind:{Kind::Contains,Kind::StartsWith,Kind::EndsWith}){
        auto descriptor=raw(kind,literal(d::Value("abc")),literal(d::Value("b")));check(!descriptor->resolved()&&descriptor->data_type()==d::LogicalType::BOOLEAN,"unbound StringPredicate keeps source Boolean result");
        check(descriptor->children().size()==2&&descriptor->input_types().size()==(kind==Kind::Contains?2:3),"source paired zip contract with two children and duplicated requirements");
        auto bound=lemo::bind_native_string_predicate(f.connection,descriptor);check(bound->resolved()&&bound->foldable()&&bound->null_intolerant()&&!bound->nullable(),"native direct string predicate metadata");check(bound->clone()->fast_equals(*bound),"predicate clone retains binding");
        check(f.compiler.evaluate_constant(bound)==d::Value::BOOLEAN(kind==Kind::Contains),"source plain string predicate examples");
        auto stale=planning_cast<const c::StringPredicate>(bound->with_new_children({literal(d::Value::BIGINT(1)),bound->right()}));check(!stale->binding_matches_input(),"predicate input type change invalidates binding");rejects([&]{lemo::restore_native_string_predicate(f.connection,*stale);},"valid native definition provider");
        rejects([&]{predicate(f,kind,number(1),literal(d::Value("1")));},"UNEXPECTED_INPUT_TYPE");
        rejects([&]{predicate(f,kind,literal(d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1)})),number(1));},"UNEXPECTED_INPUT_TYPE");
        auto a=attr("a",true,d::LogicalType::VARCHAR),b=attr("b",true,d::LogicalType::VARCHAR);Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});auto nested=predicate(f,kind,planning_node<c::If>(c::Literal::true_literal(),a,literal(d::Value(""))),b);
        check(execute_branch(f,project(nested,leaf),leaf,Rows{{d::Value("abc"),d::Value("b")}})==std::vector<std::string>{kind==Kind::Contains?"true":"false"},"predicate compiles full child expression");
    }
    auto valid=predicate(f,Kind::Contains,literal(d::Value("abc")),literal(d::Value("b")));auto fake=planning_node<c::Contains>(valid->left(),valid->right(),planning_node<Lookalike>(valid->function()));check(fake->binding_matches_input(),"predicate lookalike facts");rejects([&]{f.compiler.compile(fake);},"valid native definition provider");
    auto wrong=planning_node<c::StartsWith>(valid->left(),valid->right(),valid->function());check(!wrong->binding_matches_input(),"predicate kinds cannot share a binding");
}
void source_consumers(Fixture &f){
    for(auto kind:{Kind::Contains,Kind::StartsWith,Kind::EndsWith}){
        c::Origin origin;origin.line=19;auto descriptor=c::CurrentOrigin::with_origin(origin,[&]{return raw(kind,literal(d::Value("abc")),literal(d::Value("a")));});
        const c::TreeNodeTag<std::string> tag{"string-predicate-test"};descriptor->set_tag_value(tag,std::string("kept"));
        auto expression=lemo::bind_native_string_predicate(f.connection,descriptor);check(expression->origin().line==19&&expression->get_tag_value(tag)==std::optional<std::string>{"kept"},"predicate binding preserves Origin/tag");
        auto bad=f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")),d::LogicalType::INTEGER));
        auto inactive=predicate(f,kind,f.compiler.bind_cast(planning_node<c::Cast>(bad,d::LogicalType::VARCHAR)),literal(d::Value("a")));
        auto branch=planning_node<c::If>(c::Literal::true_literal(),expression,inactive);auto a=attr("a");Plan leaf=planning_node<c::LocalRelation>(Attrs{a});auto original=project(branch,leaf);
        auto fold=folding(f);auto optimized=fold->apply(original);
        auto constant=planning_cast<const c::Literal>(value(optimized));check(bool(constant),"StringPredicate uses native ConstantFolding evaluator");
        const std::vector<std::string> expected{kind==Kind::EndsWith?"false":"true"};
        check(execute_branch(f,original,leaf,Rows{{1}})==expected&&execute_branch(f,optimized,leaf,Rows{{1}})==expected,
            "predicate folding matches fixed result and skips unselected cast error");
    }
}
void collation(Fixture &f){
    auto type=d::LogicalType::VARCHAR_COLLATION("nocase");auto left=attr("a",false,type),right=attr("b",false,type);Plan leaf=planning_node<c::LocalRelation>(Attrs{left,right});
    for(auto kind:{Kind::Contains,Kind::StartsWith,Kind::EndsWith}){
        auto expression=predicate(f,kind,left,right);auto expected=f.connection.Query(std::string("SELECT ")+name(kind)+"('ABC' COLLATE nocase,'bc' COLLATE nocase)")->Collection().GetValue(0,0).ToString();
        check(execute_branch(f,project(expression,leaf),leaf,Rows{{d::Value("ABC"),d::Value("bc")}})==std::vector<std::string>{expected},"collated attributes use actual frozen native preparation");
    }
    auto contains=f.connection.Query("SELECT contains('ABC' COLLATE nocase,'bc'),starts_with('ABC' COLLATE nocase,'ab'),ends_with('ABC' COLLATE nocase,'bc')");check(!contains->HasError(),"native collation probe");
    check(contains->Collection().GetValue(0,0)==d::Value::BOOLEAN(true)&&contains->Collection().GetValue(1,0)==d::Value::BOOLEAN(true)&&contains->Collection().GetValue(2,0)==d::Value::BOOLEAN(false),"native suffix differs from contains/prefix collation preparation");
}
void restoration(){
    for(auto kind:{Kind::Contains,Kind::StartsWith,Kind::EndsWith}){
        Expr frozen;{Fixture producer;auto t=d::LogicalType::VARCHAR_COLLATION("nocase");auto a=attr("a",false,t),b=attr("b",false,t);auto bound=predicate(producer,kind,a,b);frozen=bound;}
        Fixture consumer;auto expression=planning_cast<const c::StringPredicate>(frozen);auto restored=lemo::restore_native_string_predicate(consumer.connection,*expression);check(bool(restored),"collated predicate restores after producer destruction");
        Attrs attributes{planning_cast<const c::AttributeReference>(expression->left()),planning_cast<const c::AttributeReference>(expression->right())};Plan leaf=planning_node<c::LocalRelation>(attributes);
        auto expected=consumer.connection.Query(std::string("SELECT ")+name(kind)+"('ABC' COLLATE nocase,'bc' COLLATE nocase)");check(!expected->HasError(),"restored predicate SQL oracle");
        check(execute_branch(consumer,project(expression,leaf),leaf,Rows{{d::Value("ABC"),d::Value("bc")}})==std::vector<std::string>{expected->Collection().GetValue(0,0).ToString()},"new-instance restored predicate executes complete serialized Task");
        d::DuckDB collated_database(nullptr);
        d::Connection collated(collated_database);
        auto set = collated.Query("SET default_collation='nocase'");
        check(!set->HasError(), "configure independent collation environment");
        rejects([&] { lemo::restore_native_string_predicate(collated, *expression); }, "default collation environment changed");
        d::DuckDB dialect_database(nullptr);
        d::Connection other_dialect(dialect_database);
        set = other_dialect.Query("SET dialect_compatibility_mode='spark'");
        check(!set->HasError(), "configure independent dialect");
        rejects([&] { lemo::restore_native_string_predicate(other_dialect, *expression); }, "binding environment changed");
    }
}
} // namespace

TEST(CatalystStringPredicate, NativeCollationRestore) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        native_collation_restore(f);
    });
    host.close();
}

TEST(CatalystStringPredicate, Matrix) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        matrix(f);
    });
    host.close();
}

TEST(CatalystStringPredicate, Contracts) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        contracts(f);
    });
    host.close();
}

TEST(CatalystStringPredicate, SourceConsumers) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        source_consumers(f);
    });
    host.close();
}

TEST(CatalystStringPredicate, Collation) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        collation(f);
    });
    host.close();
}

TEST(CatalystStringPredicate, Restoration) {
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
