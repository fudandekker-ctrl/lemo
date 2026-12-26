#include "gtest_runner.hpp"
#include "lemo/native_planning/catalyst_like.hpp"
#include "lemo/native_planning/scalar_selection.hpp"
#include <algorithm>
#include "lemo/execution/planning_heap.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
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
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected StringPredicate rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};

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
    f.connection.context->RunFunctionInTransaction([&]{
        d::MemoryStream stream;d::BinarySerializer::Serialize(*native,stream);stream.Rewind();
        d::bound_parameter_map_t parameters;native=d::BinaryDeserializer::Deserialize<d::LogicalOperator>(stream,*f.connection.context,parameters);native->ResolveOperatorTypes();
    });
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}




using Patterns = c::MultiLikeBase::Patterns;
e::PlanningBorrow<const c::MultiLikeBase> multi(int kind, Expr child, Patterns patterns) {
    switch (kind) {
    case 0: return planning_node<c::LikeAll>(child, patterns);
    case 1: return planning_node<c::NotLikeAll>(child, patterns);
    case 2: return planning_node<c::LikeAny>(child, patterns);
    case 3: return planning_node<c::NotLikeAny>(child, patterns);
    }
    throw std::logic_error("invalid MultiLike kind");
}
std::string sql_text(const std::string &s) {
    if (s.find('\0') != std::string::npos) {
        std::string result = "(''";
        for (unsigned char ch : s) result += "||chr(" + std::to_string(int(ch)) + ")";
        return result + ")";
    }
    std::string result = "'";
    for (char ch : s) { result += ch; if (ch == '\'') result += '\''; }
    return result + "'";
}
std::vector<std::string> sql_results(Fixture &f, const std::string &sql) {
    auto result = f.connection.Query(sql); result->Complete();
    if (result->HasError()) result->ThrowError();
    std::vector<std::string> values;
    for (size_t i=0;i<result->RowCount();++i) values.push_back(result->Collection().GetValue(0,i).ToString());
    return values;
}
void like_matrix(Fixture &f) {
    auto a=attr("a",true,d::LogicalType::VARCHAR), b=attr("b",true,d::LogicalType::VARCHAR);
    Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    for (char16_t escape : {u'\\',u'#',u'/',u'\0'}) {
        Rows rows{{"Spark SQL","Spark%"},{"ABC","a%"},{"三重的","_重_"},{"a€a","_€_"},{"a\nb","a_b"},{"a\nb","a%b"},{"",""},{"abc",""},{"","%"},{d::Value(d::LogicalType::VARCHAR),"%"},{"abc",d::Value(d::LogicalType::VARCHAR)}};
        const std::string esc(1,static_cast<char>(escape));
        rows.push_back({"a_b","a"+esc+"_b"});
        // DuckDB permits an escape before an ordinary character; Spark rejects it.
        rows.push_back({"a",esc+"a"});
        rows.push_back({"a%b","a"+esc+"%b"});
        rows.push_back({"a"+esc+"b","a"+esc+esc+"b"});
        auto expression=lemo::bind_native_like(f.connection,planning_node<c::Like>(a,b,escape));
        std::string values="(VALUES ";
        for(size_t i=0;i<rows.size();++i){if(i)values+=",";values+="(";
            for(size_t j=0;j<2;++j){if(j)values+=",";values+=rows[i][j].IsNull()?"NULL::VARCHAR":sql_text(rows[i][j].GetValue<std::string>());}values+=")";}
        values+=") t(a,b)";
        // chr(0) is a one-byte escape, distinct from the empty escape SQL form.
        auto expected=sql_results(f,"SELECT like_escape(a,b,chr("+std::to_string(int(escape))+")) FROM "+values);
        check(execute_branch(f,project(expression,leaf),leaf,rows)==expected,"Like native SQL oracle including Unicode/NULL/escape");
        check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"Like empty Task");
        // The trailing-escape error is DuckDB's error domain, not Spark's regex validator.
        const auto bad_pattern="a"+esc;
        auto oracle=f.connection.Query("SELECT like_escape('a',"+sql_text(bad_pattern)+",chr("+std::to_string(int(escape))+"))");
        check(oracle->HasError(),"DuckDB independent trailing escape oracle must fail");
        rejects([&]{execute_branch(f,project(expression,leaf),leaf,Rows{{"a",bad_pattern}});},"escape");
    }
}
void multi_matrix(Fixture &f) {
    auto a=attr("a",true,d::LogicalType::VARCHAR); Plan leaf=planning_node<c::LocalRelation>(Attrs{a});
    const Rows rows{{"foo"},{"bar"},{""},{"三重的"},{d::Value(d::LogicalType::VARCHAR)}};
    const std::vector<Patterns> patterns{{},{std::nullopt},{"%foo%","%oo"},{"%foo%","%bar%"},{std::nullopt,"%foo%"},{"%foo%",std::nullopt},{"%foo%","%foo%"},{"_重_","%"},{""},{"%yoo%",std::nullopt}};
    for(int kind=0;kind<4;++kind)for(const auto &ps:patterns){
        auto expression=lemo::bind_native_multi_like(f.connection,multi(kind,a,ps));
        check(expression->node_name()==multi(kind,a,ps)->node_name(),"native qualification retains concrete source class");
        const auto selected = lemo::native_scalar_selection(*expression->function());
        const char *logical[] = {"LIKE ALL", "NOT LIKE ALL", "LIKE ANY", "NOT LIKE ANY"};
        std::string physical = "main.list_transform";
        if (std::any_of(ps.begin(), ps.end(), [](const auto &p) { return p.has_value(); }))
            physical += kind % 2 ? "+main.not_like_escape" : "+main.like_escape";
        check(selected && selected->logical_name == logical[kind] && selected->native_name == physical &&
            selected->kernel == lemo::NativeScalarKernel::Expression, "MultiLike reports only the selected kernels");
        std::string body=kind<2?"true":"false";
        for(const auto &p:ps){std::string term=p?"like_escape(a,"+sql_text(*p)+",chr(92))":"NULL::BOOLEAN";if(kind%2)term="NOT ("+term+")";body="("+body+(kind<2?" AND ":" OR ")+term+")";}
        auto expected=sql_results(f,"SELECT CASE WHEN a IS NULL THEN NULL ELSE "+body+" END FROM (VALUES ('foo'),('bar'),(''),('三重的'),(NULL::VARCHAR)) t(a)");
        check(execute_branch(f,project(expression,leaf),leaf,rows)==expected,"MultiLike source quantifier/per-pattern NOT/NULL/empty/duplicate semantics");
        check(execute_branch(f,project(expression,leaf),leaf,{}).empty(),"MultiLike empty Task");
    }
    // Spark 4.0.1 RegexpExpressionsSuite explicit cases: NOT applies to each pattern.
    const std::vector<std::string> expected{"false","false","true","true"};
    for(int kind=0;kind<4;++kind){auto expression=lemo::bind_native_multi_like(f.connection,multi(kind,a,{"%oo%","%yoo%"}));check(execute_branch(f,project(expression,leaf),leaf,Rows{{"foo"}})==std::vector<std::string>{expected[kind]},"Spark literal source examples");}
}
// Matching public facts do not authorize a foreign definition provider.
template<class Definition> class ForeignFacts : public Definition {
protected:
    using Fields=c::PlanningFields<cppgc::Member<const Definition>>;
    static Fields prepare_fields(e::PlanningOwnerAccess &access,e::PlanningBorrow<const Definition> original){
        return Fields(std::make_tuple(access.member(original)));
    }
    ForeignFacts(e::PlanningOwnerAccess &access,Fields &&fields)noexcept:Definition(access),fields_(std::move(fields)){}
    auto original()const{auto access=e::CurrentAccess::get();return access.local(fields_.template get<0>());}
public:
    void Trace(cppgc::Visitor *visitor)const override{Definition::Trace(visitor);fields_.Trace(visitor);}
    bool result_nullable()const override{return original()->result_nullable();}
    std::vector<c::AnnotatedType> input_types()const override{return original()->input_types();}
    const c::AnnotatedType &result_type()const override{return original()->result_type();}
    const std::string &debug_name()const override{return original()->debug_name();}
    bool deterministic()const override{return original()->deterministic();}
    bool throwable()const override{return original()->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}
    size_t hash_code()const override{return original()->hash_code();}
private:const Fields fields_;
};
class ForeignLike final:public ForeignFacts<c::NativeLikeDefinition>{
    struct GCArgs{Fields fields;};
    friend struct c::NodeFactory<ForeignLike>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::PlanningBorrow<const c::NativeLikeDefinition> original){
        return {prepare_fields(access,std::move(original))};
    }
public:
    ForeignLike(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:ForeignFacts(access,std::move(args.fields)){}
    char16_t escape_char()const override{return original()->escape_char();}
};
class ForeignMulti final:public ForeignFacts<c::NativeMultiLikeDefinition>{
    struct GCArgs{Fields fields;};
    friend struct c::NodeFactory<ForeignMulti>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::PlanningBorrow<const c::NativeMultiLikeDefinition> original){
        return {prepare_fields(access,std::move(original))};
    }
public:
    ForeignMulti(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:ForeignFacts(access,std::move(args.fields)){}
    const Patterns &patterns()const override{return original()->patterns();}
    bool matches_all()const override{return original()->matches_all();}
    bool is_not_specified()const override{return original()->is_not_specified();}
};
void binding_contracts(Fixture &f) {
    auto a=attr("a",true,d::LogicalType::VARCHAR), b=attr("b",true,d::LogicalType::VARCHAR);
    c::Origin origin;origin.line=23;
    auto descriptor=c::CurrentOrigin::with_origin(origin,[&]{return planning_node<c::Like>(a,b);});
    const c::TreeNodeTag<std::string> tag{"like-native-origin"};descriptor->set_tag_value(tag,std::string("kept"));
    auto like=lemo::bind_native_like(f.connection,descriptor);
    check(like->origin().line==23&&like->get_tag_value(tag)==std::optional<std::string>{"kept"},"native Like preserves Origin and tags");
    check(like->binding_matches_input()&&like->clone()->fast_equals(*like),"Like definition survives copying");
    auto foreign=like->with_native_definition(planning_node<ForeignLike>(like->function()));
    check(foreign->binding_matches_input(),"foreign Like advertises matching input facts");
    rejects([&]{lemo::restore_native_like(f.connection,*foreign);},"valid native definition provider");
    auto wrong=planning_node<c::Like>(a,b,u'#',like->function());check(!wrong->binding_matches_input(),"Like escape is frozen");
    rejects([&]{lemo::restore_native_like(f.connection,*wrong);},"");
    auto stale=planning_cast<const c::Like>(like->with_new_children({number(1),b}));check(!stale->binding_matches_input(),"Like type change invalidates binding");
    rejects([&]{lemo::restore_native_like(f.connection,*stale);},"");
    rejects([&]{lemo::bind_native_like(f.connection,planning_node<c::Like>(a,b,u'€'));},"");
    auto collated=attr("c",true,d::LogicalType::VARCHAR_COLLATION("nocase"));
    rejects([&]{lemo::bind_native_like(f.connection,planning_node<c::Like>(collated,b));},"");
    rejects([&]{f.compiler.compile(planning_node<c::Like>(literal(d::Value("x")),literal(d::Value("%"))));},"");
    for(int kind=0;kind<4;++kind){
        auto bound=lemo::bind_native_multi_like(f.connection,multi(kind,a,{"a",std::nullopt,"a"}));
        check(bound->binding_matches_input()&&bound->clone()->fast_equals(*bound),"MultiLike definition survives copying");
        auto foreign_multi=bound->with_native_definition(planning_node<ForeignMulti>(bound->function()));
        check(foreign_multi->binding_matches_input(),"foreign MultiLike advertises matching facts");
        rejects([&]{lemo::restore_native_multi_like(f.connection,*foreign_multi);},"valid native definition provider");
        auto changed=bound->with_new_patterns({std::nullopt,"a","a"});check(!changed->binding_matches_input(),"pattern order participates in frozen definition");
        rejects([&]{lemo::restore_native_multi_like(f.connection,*changed);},"");
        auto other=multi((kind+1)%4,a,bound->patterns())->with_native_definition(bound->function());check(!other->binding_matches_input(),"quantifier and per-pattern negation participate in definition");
        rejects([&]{lemo::restore_native_multi_like(f.connection,*other);},"");
        auto changed_type=planning_cast<const c::MultiLikeBase>(bound->with_new_children({number(1)}));check(!changed_type->binding_matches_input(),"MultiLike input type frozen");
        rejects([&]{lemo::restore_native_multi_like(f.connection,*changed_type);},"");
        rejects([&]{f.compiler.compile(multi(kind,literal(d::Value("x")),{"%"}));},"");
        rejects([&]{lemo::bind_native_multi_like(f.connection,multi(kind,collated,{"%"}));},"");
    }
}
void restoration() {
    Expr frozen_like;std::vector<e::PlanningBorrow<const c::MultiLikeBase>> frozen_multi;
    auto a=attr("a",true,d::LogicalType::VARCHAR);Plan leaf=planning_node<c::LocalRelation>(Attrs{a});
    {Fixture producer;frozen_like=lemo::bind_native_like(producer.connection,planning_node<c::Like>(a,literal(d::Value("%oo%"))));for(int k=0;k<4;++k)frozen_multi.push_back(lemo::bind_native_multi_like(producer.connection,multi(k,a,{"%oo%",std::nullopt})));}
    Fixture consumer;
    check(execute_branch(consumer,project(frozen_like,leaf),leaf,Rows{{"foo"}})==std::vector<std::string>{"true"},"Like cross-instance frozen Task restore");
    const std::vector<std::string> expected_foo{"NULL","false","true","NULL"};
    for(size_t kind=0;kind<frozen_multi.size();++kind){
        const std::vector<std::string> expected{expected_foo[kind],"NULL"};
        for(int pass=0;pass<2;++pass)
            check(execute_branch(consumer,project(frozen_multi[kind],leaf),leaf,Rows{{"foo"},{d::Value(d::LogicalType::VARCHAR)}})==expected,
                "each repeated cross-instance MultiLike restore matches fixed quantifier and NULL results");
    }
    check(!consumer.connection.Query("SET default_collation='nocase'")->HasError(),"change default collation fixture");
    rejects([&]{lemo::restore_native_like(consumer.connection,*planning_cast<const c::Like>(frozen_like));},"");
    for(const auto &m:frozen_multi)rejects([&]{lemo::restore_native_multi_like(consumer.connection,*m);},"");
    check(!consumer.connection.Query("SET default_collation='' ")->HasError(),"reset default collation fixture");
    check(!consumer.connection.Query("SET dialect_compatibility_mode='spark'")->HasError(),"change dialect fixture");
    rejects([&]{lemo::restore_native_like(consumer.connection,*planning_cast<const c::Like>(frozen_like));},"");
    for(const auto &m:frozen_multi)rejects([&]{lemo::restore_native_multi_like(consumer.connection,*m);},"");
}
void evaluate_once(Fixture &f) {
    // Same test-worker native volatile probe as project_test.cpp. Replace the
    // input slot, never the lambda's bound parameter; DuckDB executes all work.
    auto a=attr("a",true,d::LogicalType::VARCHAR);
    for(int kind=0;kind<4;++kind)for(const Patterns &patterns:std::vector<Patterns>{{},{"%","f%","%o"}}){
        auto bound=lemo::bind_native_multi_like(f.connection,multi(kind,a,patterns));
        auto native=lemo::restore_native_multi_like(f.connection,*bound);int64_t calls=0;size_t replaced=0;
        d::ScalarFunction probe("like_once_probe",d::vector<d::LogicalType>{},d::LogicalType::VARCHAR,[&](d::DataChunk &input,d::ExpressionState &,d::Vector &out){for(d::idx_t i=0;i<input.size();++i){++calls;out.SetValue(i,calls%2?d::Value("foo"):d::Value(d::LogicalType::VARCHAR));}});probe.SetVolatile();
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(native,[&](d::BoundReferenceExpression &reference,d::unique_ptr<d::Expression> &node){
            if(reference.Index()!=0 || reference.GetReturnType()!=d::LogicalType::VARCHAR)return;
            node=d::make_uniq<d::BoundFunctionExpression>(d::BoundScalarFunction(probe),d::vector<d::unique_ptr<d::Expression>>{},nullptr);++replaced;
        });
        check(replaced==1,"MultiLike single native input capture");
        d::DataChunk input;input.Initialize(d::Allocator::DefaultAllocator(),{d::LogicalType::INTEGER});input.SetChildCardinality(7);
        f.connection.context->RunFunctionInTransaction([&]{d::ExpressionExecutor executor(*f.connection.context,*native);d::Vector output(d::LogicalType::BOOLEAN);executor.ExecuteExpression(input,output);for(d::idx_t i=0;i<7;++i){const auto actual=output.GetValue(i);const bool expected=patterns.empty()?kind<2:kind%2==0;check(i%2?actual.IsNull():!actual.IsNull()&&actual.GetValue<bool>()==expected,"volatile child preserves fixed MultiLike truth values and NULL rows");}});
        check(calls==7,"MultiLike evaluates volatile child exactly once per input row including empty patterns");
    }
}
} // namespace

TEST(CatalystLikeFamilyNative, LikeMatrix) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        like_matrix(f);
    });
    host.close();
}

TEST(CatalystLikeFamilyNative, MultiMatrix) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        multi_matrix(f);
    });
    host.close();
}

TEST(CatalystLikeFamilyNative, BindingContracts) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        binding_contracts(f);
    });
    host.close();
}

TEST(CatalystLikeFamilyNative, Restoration) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        restoration();
    });
    host.close();
}

TEST(CatalystLikeFamilyNative, EvaluateOnce) {
    e::PlanningHeapHost host;
    host.invoke([](e::PlanningOwnerAccess &) {
        Fixture f;
        evaluate_once(f);
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
