#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <duckdb/function/cast/cast_function_set.hpp>
#include "lemo/catalyst/optimizer/combine_concats.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/catalyst/optimizer/null_propagation.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/boolean_simplification.hpp"
#include "lemo/catalyst/optimizer/optimize_in.hpp"
#include "lemo/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/exists.hpp"
#include "lemo/catalyst/expressions/objects/assert_not_null.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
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
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected NullPropagation rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return planning_node<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return planning_node<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return planning_cast<const c::Alias>(planning_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};lemo::NativePlanningConnection owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));d::Connection &connection=*owner.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    e::PlanningBorrow<const c::AttributeReference>a=attr("a"),b=attr("b",false);Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
};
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
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}


using Kind=c::NativeConcatKind;
auto concat(Fixture &f,c::Expression::Children children,Kind kind=Kind::Operator){return lemo::bind_native_concat(f.connection,std::move(children),kind);}
auto cast_string(Fixture &f,Expr child){return f.compiler.bind_cast(planning_node<c::Cast>(std::move(child),d::LogicalType::VARCHAR));}
using NativeCapture=c::QualifiedNative<lemo::NativePlanningConnection>;
c::CombineConcats::Bindings bindings(const lemo::NativePlanningConnection &owner){auto access=c::CurrentAccess::get();c::CombineConcats::Bindings result;
    result.can_flatten=decltype(result.can_flatten)::make(access,std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const c::Concat &outer,const c::Concat &inner)->bool{return lemo::can_flatten_native_concat(outer,inner);});
    result.can_distribute_cast=decltype(result.can_distribute_cast)::make(access,c::qualify_native(owner),[](e::PlanningOwnerAccess &,const NativeCapture &capture,const c::Concat &outer,const c::Cast &cast,const c::Concat &inner)->bool{return lemo::can_distribute_native_concat_cast(*capture.get().get(),outer,cast,inner);});
    result.bind_concat=decltype(result.bind_concat)::make(access,c::qualify_native(owner),[](e::PlanningOwnerAccess &,const NativeCapture &capture,const c::Concat &original,c::Expression::Children children)->e::PlanningBorrow<const c::Concat>{return lemo::bind_native_concat(*capture.get().get(),std::move(children),original.function()->kind());});return result;
}
class Executor final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{std::tuple<NativeCapture> fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(e::PlanningOwnerAccess &,Fixture &fixture){return {{c::qualify_native(fixture.owner)}};}
public:
    Executor(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "SourceCombineConcats";}
    std::vector<Batch>batches()const override{return {{"CombineConcatsSuite",fixed_point(50),{planning_node<c::CombineConcats>(bindings(fields_.get<0>().get()))}}};}

private:c::PlanningFields<NativeCapture> fields_;
};
void shapes(Fixture &f){
    auto a=literal(d::Value("a")),b=literal(d::Value("b")),c1=literal(d::Value("c")),d1=literal(d::Value("d"));auto expected=concat(f,{a,b,c1,d1});
    for(const auto &expression:std::vector<Expr>{concat(f,{concat(f,{a,b}),c1,d1}),concat(f,{a,concat(f,{b,c1}),d1}),concat(f,{a,b,concat(f,{c1,d1})}),concat(f,{concat(f,{a,concat(f,{b,concat(f,{c1,d1})})})})}){
        auto result=value(planning_node<Executor>(f)->execute(project(expression,f.leaf)));check(result->fast_equals(*expected),"source nested positions/depth preserve left-to-right flattened order");
    }
    auto blob=literal(d::Value::BLOB_RAW(std::string_view("c",1))),blob2=literal(d::Value::BLOB_RAW(std::string_view("d",1)));auto original=concat(f,{concat(f,{a,b}),cast_string(f,concat(f,{blob,blob2}))});
    auto result=planning_cast<const c::Concat>(value(planning_node<Executor>(f)->execute(project(original,f.leaf))));check(result->children().size()==4&&result->children()[0]==a&&result->children()[1]==b,"source mixed string/BLOB Cast branch expands in order");
    for(size_t i=2;i<4;++i){auto converted=planning_cast<const c::Cast>(result->children()[i]);check(converted&&converted->binding_matches_input()&&converted->data_type()==d::LogicalType::VARCHAR,"distributed Cast preserves valid native binding");}
    auto empty=concat(f,{});check(empty->data_type()==d::LogicalType::VARCHAR&&empty->foldable()&&!empty->nullable(),"source empty Concat is foldable nonnull VARCHAR identity");
    auto op=concat(f,{a,literal(d::Value(d::LogicalType::VARCHAR))});auto fun=concat(f,{a,literal(d::Value(d::LogicalType::VARCHAR))},Kind::Function);check(op->nullable()&&!fun->nullable()&&!op->fast_equals(*fun),"native NULL policy is explicit immutable identity");
    auto mixed=concat(f,{concat(f,{a,b},Kind::Function),c1});auto kept=value(planning_node<Executor>(f)->execute(project(mixed,f.leaf)));check(kept==mixed,"different NULL policies form a flatten barrier");
    auto list_type=d::LogicalType::LIST(d::LogicalType::INTEGER);auto list1=literal(d::Value::LIST(d::LogicalType::INTEGER,{1})),list2=literal(d::Value::LIST(d::LogicalType::INTEGER,{2}));
    auto list_cast=cast_string(f,concat(f,{list1,list2}));auto list_root=concat(f,{a,list_cast});check(value(planning_node<Executor>(f)->execute(project(list_root,f.leaf)))==list_root,"LIST text conversion is not distributed");
    auto stale=planning_node<c::Concat>(c::Expression::Children{a,b},expected->function());check(!stale->binding_matches_input()&&!stale->resolved(),"Concat arity changes invalidate native definition");
    rejects([&]{planning_node<c::CombineConcats>()->apply(project(concat(f,{concat(f,{a,b}),c1}),f.leaf));},"qualification service");
    rejects([&]{planning_node<c::CombineConcats>()->apply(nullptr);},"null CombineConcats");
    rejects([&]{concat(f,{number(1)});},"prepared string, binary or array");
}
void explicit_native_coercion(Fixture &f){
    auto type=d::LogicalType::ARRAY(d::LogicalType::INTEGER,2);auto a=attr("a",true,type),b=attr("b",true,type),c1=attr("c",true,type);auto leaf=planning_node<c::LocalRelation>(Attrs{a,b,c1});
    auto inner=concat(f,{a,b});check(inner->data_type()==d::LogicalType::LIST(d::LogicalType::INTEGER),"native ARRAY concatenation returns LIST");
    for(const auto &child:inner->children())check(dynamic_cast<const c::Cast *>((&*child))&&child->data_type().id()==d::LogicalTypeId::LIST,"native ARRAY-to-LIST coercion is explicit in permanent LP");
    auto original=project(concat(f,{inner,c1}),leaf);auto optimized=planning_node<Executor>(f)->execute(original);check(planning_cast<const c::Concat>(value(optimized))->children().size()==3,"ARRAY-origin LIST Concat remains flattenable after explicit coercion");
    auto array=d::Value::ARRAY(d::LogicalType::INTEGER,{1,2});Rows rows{{array,array,array},{d::Value(type),array,array},{array,d::Value(type),array}};
    check(execute_branch(f,original,leaf,rows)==execute_branch(f,optimized,leaf,rows),"ARRAY-origin concatenation native Task equivalence");
    auto text=attr("text",true,d::LogicalType::VARCHAR),blob=attr("blob",true,d::LogicalType::BLOB);auto mixed_leaf=planning_node<c::LocalRelation>(Attrs{text,blob});auto mixed=concat(f,{text,blob});
    check(mixed->data_type()==d::LogicalType::VARCHAR&&dynamic_cast<const c::Cast *>((&*mixed->children()[1])),"mixed VARCHAR/BLOB coercion follows actual native binder");
    auto projected=project(mixed,mixed_leaf);check(execute_branch(f,projected,mixed_leaf,Rows{{d::Value("prefix"),d::Value::BLOB_RAW(std::string_view("\xFF",1))}})==std::vector<std::string>{"prefix\\xFF"},"mixed prepared LP returns native byte escaping in Task");
}
class Lookalike final:public c::NativeConcatDefinition {
    struct GCArgs{std::tuple<cppgc::Member<const c::NativeConcatDefinition>> fields;};friend struct c::NodeFactory<Lookalike>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,e::PlanningBorrow<const c::NativeConcatDefinition> base){return {{access.member(base)}};}
    auto base()const{return c::CurrentAccess::get().local(fields_.get<0>());}
public:
    Lookalike(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:NativeConcatDefinition(access),fields_(std::move(args.fields)){}
    Kind kind()const override{return base()->kind();}bool propagates_any_null()const override{return base()->propagates_any_null();}
    std::vector<c::AnnotatedType> input_types()const override{return base()->input_types();}const c::AnnotatedType &result_type()const override{return base()->result_type();}
    const std::string &debug_name()const override{return base()->debug_name();}bool result_nullable()const override{return base()->result_nullable();}
    bool deterministic()const override{return base()->deterministic();}bool throwable()const override{return base()->throwable();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return base()->hash_code();}
    void Trace(cppgc::Visitor *visitor)const override{NativeConcatDefinition::Trace(visitor);fields_.Trace(visitor);}
private:c::PlanningFields<cppgc::Member<const c::NativeConcatDefinition>> fields_;
};
void definition_boundaries(Fixture &f){
    auto a=attr("a",true,d::LogicalType::VARCHAR),b=attr("b",true,d::LogicalType::VARCHAR);auto leaf=planning_node<c::LocalRelation>(Attrs{a,b});auto real=concat(f,{a,b});
    auto fake=planning_node<c::Concat>(real->children().to_vector(),planning_node<Lookalike>(real->function()));auto outer=concat(f,{fake,a});
    check(fake->resolved()&&!lemo::can_flatten_native_concat(*outer,*fake),"public Concat metadata cannot forge the native definition identity");
    rejects([&]{execute_branch(f,project(fake,leaf),leaf,Rows{{d::Value("a"),d::Value("b")}});},"valid native definition provider");
    Expr frozen;{Fixture producer;frozen=concat(producer,{a,b});}
    Fixture consumer;auto fresh=concat(consumer,{a,b});check(frozen->fast_equals(*fresh),"Concat structural identity remains stable across engine instances");
    Rows rows{{d::Value("a"),d::Value("b")},{d::Value(d::LogicalType::VARCHAR),d::Value("b")}};
    const std::vector<std::string> expected{"ab","NULL"};
    check(execute_branch(consumer,project(frozen,leaf),leaf,rows)==expected &&
          execute_branch(consumer,project(fresh,leaf),leaf,rows)==expected,
          "frozen Concat differs from fixed string/NULL results after producer destruction");
    d::DuckDB other_database(nullptr);
    d::Connection other_dialect(other_database);
    auto setting=other_dialect.Query("SET dialect_compatibility_mode='spark'");check(!setting->HasError(),"Concat dialect fixture setup");
    rejects([&]{lemo::restore_native_concat(other_dialect,static_cast<const c::Concat &>(*frozen));},"binding environment changed");
}
bool custom_blob_text(d::Vector &,d::Vector &result,d::idx_t count,d::CastParameters &){result.Reference(d::Value("wrapped"),d::count_t(count));return true;}
int unused_cast_binds=0;
d::BoundCastInfo unused_list_cast(d::BindCastInput &,const d::LogicalType &,const d::LogicalType &){++unused_cast_binds;throw std::runtime_error("unused intermediate LIST cast bind");}
void custom_cast_boundaries(){
    Fixture f;d::CastFunctionSet::Get(*f.connection.context).RegisterCastFunction(d::LogicalType::BLOB,d::LogicalType::VARCHAR,d::BoundCastInfo(custom_blob_text));
    auto a=attr("a",true,d::LogicalType::BLOB),b=attr("b",true,d::LogicalType::BLOB);auto leaf=planning_node<c::LocalRelation>(Attrs{a,b});auto suffix=literal(d::Value("!"));
    auto original=project(concat(f,{cast_string(f,concat(f,{a,b})),suffix}),leaf);auto actual=planning_node<Executor>(f)->execute(original);check(value(actual)==value(original),"registered BLOB conversion blocks non-homomorphic Cast distribution");
    Rows rows{{d::Value::BLOB_RAW(std::string_view("a",1)),d::Value::BLOB_RAW(std::string_view("b",1))}};
    auto split=project(concat(f,{cast_string(f,a),cast_string(f,b),suffix}),leaf);
    check(execute_branch(f,original,leaf,rows)==execute_branch(f,actual,leaf,rows)&&execute_branch(f,original,leaf,rows)!=execute_branch(f,split,leaf,rows),"actual registered callback disproves unguarded Cast distribution");
    Fixture typing;unused_cast_binds=0;auto big=d::LogicalType::LIST(d::LogicalType::BIGINT),flt=d::LogicalType::LIST(d::LogicalType::FLOAT),dbl=d::LogicalType::LIST(d::LogicalType::DOUBLE);
    d::CastFunctionSet::Get(*typing.connection.context).RegisterCastFunction(big,flt,unused_list_cast);
    auto x=attr("x",true,big),y=attr("y",true,flt),z=attr("z",true,dbl);auto input=planning_node<c::LocalRelation>(Attrs{x,y,z});auto combined=concat(typing,{x,y,z});
    check(combined->data_type()==dbl&&unused_cast_binds==0,"native n-ary resolve_types avoids unused intermediate cast binding");
    Rows values{{d::Value::LIST(d::LogicalType::BIGINT,{d::Value::BIGINT(1)}),d::Value::LIST(d::LogicalType::FLOAT,{d::Value::FLOAT(2)}),d::Value::LIST(d::LogicalType::DOUBLE,{d::Value::DOUBLE(3)})}};
    const auto expected=d::Value::LIST(d::LogicalType::DOUBLE,{d::Value::DOUBLE(1),d::Value::DOUBLE(2),d::Value::DOUBLE(3)}).ToString();
    check(execute_branch(typing,project(combined,input),input,values)==std::vector<std::string>{expected}&&unused_cast_binds==0,"prepared native n-ary Concat preserves values without unused bind callbacks");
}
void native_matrix(Fixture &f){
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::VARCHAR,d::LogicalType::BLOB,d::LogicalType::LIST(d::LogicalType::INTEGER)}){
        auto a=attr("a",true,type),b=attr("b",true,type),c1=attr("c",true,type);auto leaf=planning_node<c::LocalRelation>(Attrs{a,b,c1});
        d::Value one=d::Value("ab"),two=d::Value("cd");
        if(type.id()==d::LogicalTypeId::BLOB){one=d::Value::BLOB_RAW(std::string_view("\xC3",1));two=d::Value::BLOB_RAW(std::string_view("\xA9",1));}
        if(type.id()==d::LogicalTypeId::LIST){one=d::Value::LIST(d::LogicalType::INTEGER,{1,d::Value(d::LogicalType::INTEGER)});two=d::Value::LIST(d::LogicalType::INTEGER,{2});}
        Rows rows{{one,two,one},{d::Value(type),two,one},{one,d::Value(type),two},{one,two,d::Value(type)},{d::Value(type),d::Value(type),d::Value(type)},{one,two,one}};
        for(auto kind:{Kind::Operator,Kind::Function}){

            auto original=project(concat(f,{a,concat(f,{b,c1},kind)},kind),leaf);auto optimized=planning_node<Executor>(f)->execute(original);auto result=planning_cast<const c::Concat>(value(optimized));check(result->children().size()==3,"native scalar matrix actually flattens nested Concat");
            if(type.id()!=d::LogicalTypeId::BLOB||kind!=Kind::Function)check(result->children().to_vector()==c::Expression::Children{a,b,c1},"no unnecessary native coercion is introduced");
            for(bool empty:{false,true})check(execute_branch(f,original,leaf,empty?Rows{}:rows)==execute_branch(f,optimized,leaf,empty?Rows{}:rows),"Concat native Task preserves types/NULL/duplicates/empty input");
        }
        if(type.id()==d::LogicalTypeId::BLOB){
            auto original=project(concat(f,{cast_string(f,concat(f,{a,b})),cast_string(f,c1)}),leaf);auto optimized=planning_node<Executor>(f)->execute(original);check(planning_cast<const c::Concat>(value(optimized))->children().size()==3,"BLOB Cast distribution actually occurs");
            check(execute_branch(f,original,leaf,rows)==execute_branch(f,optimized,leaf,rows),"BLOB Cast distribution preserves native byte escaping and NULLs");
        }
    }
    auto a=attr("a",true,d::LogicalType::VARCHAR);auto leaf=planning_node<c::LocalRelation>(Attrs{a});Rows rows{{d::Value("x")},{d::Value(d::LogicalType::VARCHAR)}};
    for(auto kind:{Kind::Operator,Kind::Function})for(const auto &expression:std::vector<Expr>{concat(f,{},kind),concat(f,{a},kind),concat(f,{concat(f,{},kind),a},kind)}){
        auto original=project(expression,leaf);auto optimized=planning_node<Executor>(f)->execute(original);check(execute_branch(f,original,leaf,rows)==execute_branch(f,optimized,leaf,rows),"zero/single/empty nested identity lowers to native expressions without materialization");
    }
}
void semantic_probes(Fixture &f){
    const auto query=[&](const std::string &sql){auto result=f.connection.Query(sql);result->Complete();if(result->HasError())result->ThrowError();return result;};
    auto strings=query("SELECT concat(NULL::VARCHAR,'x'), NULL::VARCHAR || 'x'");
    check(strings->Collection().GetValue(0,0)==d::Value("x")&&strings->Collection().GetValue(1,0).IsNull(),"native function concat skips NULL while operator propagates NULL");
    auto lists=query("SELECT concat([1],NULL::INTEGER[]), [1] || NULL::INTEGER[]");
    check(!lists->Collection().GetValue(0,0).IsNull()&&lists->Collection().GetValue(1,0).IsNull(),"native list concat and operator have distinct NULL behavior");
    auto text=query("SELECT CAST([1] || [2] AS VARCHAR), CAST([1] AS VARCHAR) || CAST([2] AS VARCHAR)");
    check(!d::Value::NotDistinctFrom(text->Collection().GetValue(0,0),text->Collection().GetValue(1,0)),"LIST text conversion is not distributive across concatenation");
    auto blobs=query("SELECT CAST(unhex('C3') || unhex('A9') AS VARCHAR), CAST(unhex('C3') AS VARCHAR) || CAST(unhex('A9') AS VARCHAR)");
    check(d::Value::NotDistinctFrom(blobs->Collection().GetValue(0,0),blobs->Collection().GetValue(1,0)),"native BLOB escaping is bytewise across UTF8 byte boundaries");
}
} // namespace

TEST(CatalystCombineConcats, SemanticProbes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        semantic_probes(f);
    });
}

TEST(CatalystCombineConcats, Shapes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        shapes(f);
    });
}

TEST(CatalystCombineConcats, NativeMatrix) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_matrix(f);
    });
}

TEST(CatalystCombineConcats, ExplicitNativeCoercion) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        explicit_native_coercion(f);
    });
}

TEST(CatalystCombineConcats, DefinitionBoundaries) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        definition_boundaries(f);
    });
}

TEST(CatalystCombineConcats, CustomCastBoundaries) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        custom_cast_boundaries();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
