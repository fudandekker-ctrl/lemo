#include "gtest_runner.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/catalyst/optimizer/simplify_case_conversion_expressions.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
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
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
namespace {
namespace c=lemo::catalyst;namespace e=lemo::execution;namespace d=duckdb;
using Access=e::PlanningOwnerAccess;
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
    d::DuckDB database{nullptr};
    lemo::NativePlanningConnection lease=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    d::Connection &connection=*lease.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    e::PlanningBorrow<const c::AttributeReference>a=attr("a"),b=attr("b",false);Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    using Captures=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>>;
    Captures captures(){return {c::qualify_native(lease)};}
    c::CastSupport::CastFactory casts(){
        auto access=e::CurrentAccess::get();
        return c::CastSupport::CastFactory::make(access,captures(),
            [](Access &,const Captures &values,Expr child,d::LogicalType target)->e::PlanningBorrow<const c::Cast>{
                lemo::CatalystExpressionCompiler compiler(*std::get<0>(values).get().get(),c::AttributeSeq({}));
                return compiler.bind_cast(planning_node<c::Cast>(child,std::move(target)));
            });
    }
    c::NullPropagation::Bindings counts(){
        auto access=e::CurrentAccess::get();
        auto is_count=c::PlanningClosure<bool(const c::AggregateFunction &)>::make(access,std::tuple<>{},
            [](Access &,const std::tuple<> &,const c::AggregateFunction &function){return lemo::native_count_role(function)==lemo::NativeCountRole::Arguments;});
        auto count=c::PlanningClosure<e::PlanningBorrow<const c::AggregateFunction>(Expr)>::make(access,captures(),
            [](Access &,const Captures &values,Expr child)->e::PlanningBorrow<const c::AggregateFunction>{return lemo::bind_native_count(*std::get<0>(values).get().get(),child);});
        return {is_count,count};
    }
    e::PlanningBorrow<const c::NullPropagation> rule(c::NullPropagation::Options options={}){return planning_node<c::NullPropagation>(casts(),counts(),options);}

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


Expr raw_case(Fixture &f,bool upper,Expr child){
    auto function=lemo::bind_native_callable(f.connection,"main",upper?"upper":"lower",{child->data_type(),child->type_annotations()});
    return planning_node<c::ApplyFunctionExpression>(function,c::Expression::Children{child});
}
Expr bound_case(Fixture &f,bool upper,Expr child){return lemo::bind_native_case_conversion(f.connection,upper?c::CaseConversionKind::Upper:c::CaseConversionKind::Lower,std::move(child));}
auto rule(){
    auto access=e::CurrentAccess::get();
    auto qualification=c::SimplifyCaseConversionExpressions::Qualification::make(access,std::tuple<>{},
        [](Access &,const std::tuple<> &,const c::CaseConversionExpression &outer,const c::CaseConversionExpression &inner){return lemo::can_collapse_native_case_conversion(outer,inner);});
    return planning_node<c::SimplifyCaseConversionExpressions>(qualification);
}
class SourceExecutor final:public c::RuleExecutor<c::LogicalPlan>{
    using Fields=c::PlanningFields<StoredBatches>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<SourceExecutor>;
    static GCArgs prepare(Access &access){
        Batch batch{"Simplify CaseConversionExpressions",once,{rule()}};
        StoredBatches batches;batches.push_back(batch.store(access));
        return {Fields(std::make_tuple(std::move(batches)))};
    }
public:
    SourceExecutor(Access &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "SourceSimplifyStringCaseConversion";}
    std::vector<Batch>batches()const override{
        auto access=e::CurrentAccess::get();std::vector<Batch> result;
        for(const auto &batch:fields_.get<0>())result.push_back(Batch::load(access,batch));
        return result;
    }
private:Fields fields_;
};
void source_shapes(Fixture &f){
    auto a=attr("text",true,d::LogicalType::VARCHAR);auto leaf=planning_node<c::LocalRelation>(Attrs{a});
    for(bool outer:{false,true})for(bool inner:{false,true}){
        auto nested=bound_case(f,outer,bound_case(f,inner,a));auto original=project(nested,leaf);auto actual=value(planning_node<SourceExecutor>()->execute(original));
        if(outer==inner)check(actual->fast_equals(*bound_case(f,outer,a)),"source same-case structure collapses for trusted builtin");
        else check(actual==nested,"unknown Unicode cross-case input retains native composition");
        for(const auto &literal:c::Expression::Children{planning_node<c::Literal>(d::Value("aBc")),planning_node<c::Literal>(d::Value(d::LogicalType::VARCHAR))}){
            auto constant=bound_case(f,outer,bound_case(f,inner,literal));
            check(value(planning_node<SourceExecutor>()->execute(project(constant,leaf)))->fast_equals(*bound_case(f,outer,literal)),"all four source branches activate with proven ASCII/NULL input");
        }
    }
    auto deep=bound_case(f,true,bound_case(f,true,bound_case(f,true,a)));
    check(value(rule()->apply(project(deep,leaf)))->fast_equals(*bound_case(f,true,a)),"source upward traversal consumes nested same-case chain in one pass");
    auto lower=planning_cast<const c::Lower>(bound_case(f,false,a));lower->set_tag_value(c::Lower::FUNC_ALIAS,std::string("lcase"));check(lower->pretty_name()=="lcase","source Lower diagnostic function alias tag");
    auto upper=planning_cast<const c::Upper>(bound_case(f,true,a));check(upper->null_intolerant()&&upper->nullable()&&upper->deterministic()&&upper->tree_pattern_bits().contains_pattern(c::TreePattern::UPPER_OR_LOWER),"native Upper metadata and source pruning pattern");
    auto nonnull=attr("text",false,d::LogicalType::VARCHAR);check(!bound_case(f,true,nonnull)->nullable(),"builtin case conversion preserves non-NULL input");
    auto changed=planning_cast<const c::Upper>(upper->with_new_children({number(1)}));check(!changed->binding_matches_input()&&!changed->resolved(),"child rewrite invalidates native case signature");
    rejects([&]{rule()->apply(Plan{});},"null SimplifyCaseConversionExpressions");
    rejects([&]{planning_node<c::SimplifyCaseConversionExpressions>()->apply(project(bound_case(f,true,bound_case(f,true,a)),leaf));},"qualification service");
}
class Lookalike final:public c::NativeCaseConversionDefinition{
    using Fields=c::PlanningFields<cppgc::Member<const c::NativeCaseConversionDefinition>>;
    struct GCArgs{Fields fields;};
    friend struct lemo::catalyst::NodeFactory<Lookalike>;
    static GCArgs prepare(Access &access,e::PlanningBorrow<const c::NativeCaseConversionDefinition> original){return {Fields(std::make_tuple(access.member(original)))};}
    e::PlanningBorrow<const c::NativeCaseConversionDefinition> original()const{auto access=e::CurrentAccess::get();return access.local(fields_.get<0>());}
public:
    Lookalike(Access &access,GCArgs &&args)noexcept:NativeCaseConversionDefinition(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{NativeCaseConversionDefinition::Trace(visitor);fields_.Trace(visitor);}

    c::CaseConversionKind kind()const override{return original()->kind();}
    std::vector<c::AnnotatedType> input_types()const override{return original()->input_types();}
    const c::AnnotatedType &result_type()const override{return original()->result_type();}
    const std::string &debug_name()const override{return original()->debug_name();}
    bool deterministic()const override{return original()->deterministic();}bool throwable()const override{return original()->throwable();}
    bool null_intolerant()const override{return original()->null_intolerant();}bool preserves_non_null()const override{return original()->preserves_non_null();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return original()->hash_code();}
private:Fields fields_;
};
void definition_boundaries(Fixture &f){
    auto a=attr("text",true,d::LogicalType::VARCHAR);auto leaf=planning_node<c::LocalRelation>(Attrs{a});auto real=planning_cast<const c::Upper>(bound_case(f,true,a));
    auto fake=planning_node<c::Upper>(a,planning_node<Lookalike>(real->function()));auto fake_outer=planning_node<c::Upper>(fake,real->function());
    check(fake->resolved()&&fake->pretty_name()==real->pretty_name(),"lookalike copies all public metadata and source operator name");
    check(!lemo::can_collapse_native_case_conversion(*fake_outer,*fake),"public operator/name/facts cannot forge native builtin provider identity");
    rejects([&]{execute_branch(f,project(fake,leaf),leaf,Rows{{d::Value("abc")}});},"valid native definition provider");
    Expr frozen;{
        Fixture producer;frozen=bound_case(producer,true,a);
    }
    Fixture consumer;auto fresh=bound_case(consumer,true,a);check(frozen->fast_equals(*fresh),"private case definitions have stable structural identity across instances");
    auto restored_reference=consumer.connection.Query("SELECT upper(v) FROM (VALUES ('Straße'::VARCHAR),(NULL::VARCHAR)) t(v)");
    restored_reference->Complete();if(restored_reference->HasError())restored_reference->ThrowError();
    std::vector<std::string> expected;
    for(size_t i=0;i<restored_reference->RowCount();++i)expected.push_back(restored_reference->Collection().GetValue(0,i).ToString());
    const Rows restore_rows{{d::Value("Straße")},{d::Value(d::LogicalType::VARCHAR)}};
    check(execute_branch(consumer,project(frozen,leaf),leaf,restore_rows)==expected &&
          execute_branch(consumer,project(fresh,leaf),leaf,restore_rows)==expected,
          "frozen native case definition differs from independent SQL after producer destruction");
    // Only this isolated user catalog is changed; the intrinsic binder remains system-qualified.
    consumer.connection.context->RunFunctionInTransaction([&]{
        auto replacement=d::LowerFun::GetFunction();replacement.SetName("upper");d::CreateScalarFunctionInfo info(std::move(replacement));info.SetSchema(d::Identifier("main"));info.internal=false;
        auto &catalog=d::Catalog::GetCatalog(*consumer.connection.context,"memory");d::MetaTransaction::Get(*consumer.connection.context).ModifyDatabase(catalog.GetAttached(),d::DatabaseModificationType::CREATE_CATALOG_ENTRY);catalog.CreateFunction(*consumer.connection.context,info);
    });
    auto oracle=consumer.connection.Query("SELECT memory.main.upper('AbC')");oracle->Complete();if(oracle->HasError())oracle->ThrowError();check(oracle->Collection().GetValue(0,0)==d::Value("abc"),"registered same-name case function really uses another native kernel");
    check(execute_branch(consumer,project(frozen,leaf),leaf,Rows{{d::Value("AbC")}})==std::vector<std::string>{"ABC"},"intrinsic scalar binder uses system catalog despite user same-name function");
    d::DuckDB other_database(nullptr);
    d::Connection other_dialect(other_database);
    auto setting=other_dialect.Query("SET dialect_compatibility_mode='spark'");check(!setting->HasError(),"consumer dialect fixture setup");
    rejects([&]{lemo::restore_native_case_conversion(other_dialect,static_cast<const c::CaseConversionExpression &>(*frozen));},"binding environment changed");
}
void native_literals(Fixture &f){
    auto a=attr("text",true,d::LogicalType::VARCHAR);auto leaf=planning_node<c::LocalRelation>(Attrs{a});Rows rows{{d::Value("ignored")},{d::Value(d::LogicalType::VARCHAR)}};
    for(bool outer:{false,true})for(bool inner:{false,true})for(const auto &text:std::vector<d::Value>{d::Value("aBc"),d::Value("İıς"),d::Value(d::LogicalType::VARCHAR)}){
        auto literal=planning_node<c::Literal>(text);auto original=project(bound_case(f,outer,bound_case(f,inner,literal)),leaf);auto actual=planning_node<SourceExecutor>()->execute(original);
        auto converted=planning_cast<const c::CaseConversionExpression>(value(actual));
        const bool safe=outer==inner||text.IsNull()||text.ToString()=="aBc";
        check((converted->child()==literal)==safe,"literal matrix distinguishes proven ASCII/NULL and unknown Unicode cross composition");
        check(execute_branch(f,original,leaf,rows)==execute_branch(f,actual,leaf,rows),"all source branches preserve native literal Task results");
    }
}
void native_rewrites(Fixture &f){
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::VARCHAR,d::LogicalType::VARCHAR_COLLATION("nocase")}){
        auto a=attr("text",true,type);auto leaf=planning_node<c::LocalRelation>(Attrs{a});Rows rows{{d::Value("İ")},{d::Value("ı")},{d::Value("ς")},{d::Value("Σ")},{d::Value("Straße")},{d::Value("aBc")},{d::Value("aBc")},{d::Value(type)}};
        for(bool outer:{false,true})for(bool inner:{false,true}){
            auto original=project(bound_case(f,outer,bound_case(f,inner,a)),leaf);auto optimized=planning_node<SourceExecutor>()->execute(original);
            check((planning_cast<const c::CaseConversionExpression>(value(optimized))->child()==a)==(outer==inner),"native Task matrix checks whether the intended rewrite actually occurred");
            for(bool empty:{false,true})check(execute_branch(f,original,leaf,empty?Rows{}:rows)==execute_branch(f,optimized,leaf,empty?Rows{}:rows),"native case simplification preserves Unicode/collation/NULL/duplicates/empty Task values");
        }
    }
}
void unicode_probe(Fixture &f){
    auto a=attr("text",true,d::LogicalType::VARCHAR);auto leaf=planning_node<c::LocalRelation>(Attrs{a});
    Rows rows{{d::Value("İ")},{d::Value("ı")},{d::Value("ς")},{d::Value("σ")},{d::Value("Σ")},{d::Value("Straße")},{d::Value("Hello")},{d::Value(d::LogicalType::VARCHAR)}};
    for(bool outer:{false,true})for(bool inner:{false,true}){
        auto nested=project(raw_case(f,outer,raw_case(f,inner,a)),leaf),single=project(raw_case(f,outer,a),leaf);
        auto before=execute_branch(f,nested,leaf,rows),after=execute_branch(f,single,leaf,rows);
        check((before==after)==(outer==inner),"fixed native Unicode cross-case composition differs while same-case is idempotent");
    }
}
void all_unicode_probe(Fixture &f){
    auto a=attr("text",true,d::LogicalType::VARCHAR);auto leaf=planning_node<c::LocalRelation>(Attrs{a});
    for(bool upper:{false,true}){
        auto nested=bound_case(f,upper,bound_case(f,upper,a)),single=bound_case(f,upper,a);
        auto equality=f.compiler.bind_equality(planning_node<c::EqualNullSafe>(nested,single));
        auto logical=project(number(1),planning_node<c::Filter>(planning_node<c::Not>(equality),leaf));
        auto input_plan=planning_node<Input>(leaf->output());auto inputs=planning_node<Inputs>(std::vector<std::pair<Plan,e::SparkPlan::Ptr>>{{leaf,input_plan}});
        auto planner=planning_node<Planner>(std::vector<Planner::StrategyPtr>{inputs,planning_node<e::BasicOperators>()});auto prepared=planning_node<e::exchange::EnsureRequirements>()->apply(planner->plan(logical).next());
        uint64_t next=1000;lemo::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
        lemo::NativeTaskInputBinding binding{input_plan,[&](d::Connection &connection,const auto &){
            // Engine-generated fixture covers every valid scalar value. Surrogate slots become ASCII space.
            auto statements=connection.ExtractStatements("SELECT chr((CASE WHEN i BETWEEN 55296 AND 57343 THEN 32 ELSE i END)::INTEGER) FROM range(0,1114112) t(i)");
            d::unique_ptr<d::LogicalOperator> input;
            connection.context->RunFunctionInTransaction([&]{d::Planner input_planner(*connection.context);input_planner.CreatePlan(std::move(statements.at(0)));input=std::move(input_planner.plan);});return input;}};
        auto native=lemo::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
        check(result->RowCount()==0,"builtin same-case composition must be idempotent over all valid Unicode scalar values");
    }
}
} // namespace

TEST(CatalystCaseConversion, UnicodeProbe) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        unicode_probe(f);
    });
    host.close();
}

TEST(CatalystCaseConversion, AllUnicodeProbe) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        all_unicode_probe(f);
    });
    host.close();
}

TEST(CatalystCaseConversion, SourceShapes) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        source_shapes(f);
    });
    host.close();
}

TEST(CatalystCaseConversion, NativeRewrites) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        native_rewrites(f);
    });
    host.close();
}

TEST(CatalystCaseConversion, DefinitionBoundaries) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        definition_boundaries(f);
    });
    host.close();
}

TEST(CatalystCaseConversion, NativeLiterals) {
    e::PlanningHeapHost host;
    host.invoke([](Access &) {
        Fixture f;
        native_literals(f);
    });
    host.close();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
