#include <duckdb/catalog/catalog.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/transaction/meta_transaction.hpp>
#include "cspark/native_planning/catalyst_case_conversion.hpp"
#include "cspark/catalyst/optimizer/simplify_case_conversion_expressions.hpp"
#include "cspark/native_planning/catalyst_callable.hpp"
#include <duckdb/planner/planner.hpp>
#include <duckdb/main/client_context.hpp>
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include "cspark/catalyst/optimizer/null_propagation.hpp"
#include "cspark/catalyst/optimizer/constant_folding.hpp"
#include "cspark/catalyst/optimizer/boolean_simplification.hpp"
#include "cspark/catalyst/optimizer/optimize_in.hpp"
#include "cspark/catalyst/analysis/eliminate_subquery_aliases.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/in_subquery.hpp"
#include "cspark/catalyst/expressions/exists.hpp"
#include "cspark/catalyst/expressions/objects/assert_not_null.hpp"
#include "cspark/catalyst/expressions/window_expressions.hpp"
#include "cspark/catalyst/rules/rule_executor.hpp"
#include "cspark/catalyst/planning/patterns.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/execution/spark_planner.hpp"
#include "cspark/execution/exchange/ensure_requirements.hpp"
#include "cspark/spark_task/region.hpp"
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
namespace c=cspark::catalyst;namespace e=cspark::execution;namespace d=duckdb;
using Expr=c::Expression::Ptr;using Plan=c::LogicalPlan::Ptr;using Attrs=c::LogicalPlan::Attributes;using Rows=std::vector<std::vector<d::Value>>;
void check(bool value,const char *message){if(!value)throw std::runtime_error(message);}
template<class F>void rejects(F action,const char *message){try{action();}catch(const std::exception &error){if(std::string(error.what()).find(message)!=std::string::npos)return;throw;}throw std::runtime_error("expected NullPropagation rejection");}
auto attr(const char *name,bool nullable=true,d::LogicalType type=d::LogicalType::INTEGER){return std::make_shared<c::AttributeReference>(name,type,nullable);}
Expr literal(d::Value value){return std::make_shared<c::Literal>(std::move(value));}Expr number(int value){return literal(d::Value::INTEGER(value));}Expr null(){return literal(d::Value(d::LogicalType::INTEGER));}
auto project(Expr value,Plan child){return std::make_shared<c::Project>(c::Project::ProjectList{std::make_shared<c::Alias>(value,"result")},child);}
Expr value(Plan plan){return std::dynamic_pointer_cast<const c::Alias>(std::dynamic_pointer_cast<const c::Project>(plan)->project_list()[0])->child();}
struct Fixture {
    d::DuckDB database{nullptr};d::Connection connection{database};cspark::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    std::shared_ptr<c::AttributeReference>a=attr("a"),b=attr("b",false);Plan leaf=std::make_shared<c::LocalRelation>(Attrs{a,b});
    c::CastSupport::CastFactory casts(){return [&](Expr child,d::LogicalType target){return compiler.bind_cast(std::make_shared<c::Cast>(child,target));};}
    c::NullPropagation::Bindings counts(){return {[](const c::AggregateFunction &function){return cspark::native_count_role(function)==cspark::NativeCountRole::Arguments;},[&](Expr child){return cspark::bind_native_count(connection,child);}};}
    c::NullPropagation rule(c::NullPropagation::Options options={}){return c::NullPropagation(casts(),counts(),options);}
};
class Input final:public e::LeafExecNode{
public:
    explicit Input(Attrs output):output_(std::move(output)){}
    Attributes output()const override{return output_;}c::PartitioningPtr output_partitioning()const override{return c::SinglePartition::instance();}
    std::string node_name()const override{return "PushdownTaskInput";}std::string arg_string(size_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_children(Children children)const override{check(children.empty(),"input leaf arity");return std::make_shared<Input>(output_);}
    Ptr copy_with_expressions(Expressions expressions)const override{check(expressions.empty(),"input expressions");return copy_with_children({});}
    bool same_parameters(const e::SparkPlan &other)const override{return output_==static_cast<const Input&>(other).output_;}
    size_t parameter_hash()const override{return output_.size();}
    BatchRDDPtr do_execute()const override{throw std::logic_error("Task fixture inputs are provided natively");}
private:const Attrs output_;
};
class Inputs final:public e::SparkStrategy{
public:
    std::vector<std::pair<Plan,e::SparkPlan::Ptr>> bindings;
    Candidates apply(const Plan &logical)const override{for(const auto &binding:bindings)if(binding.first==logical)return {binding.second};return {};}
};
class Planner final:public e::SparkPlanner{
public:std::vector<StrategyPtr> configured;std::vector<StrategyPtr> strategies()const override{return configured;}
};
d::unique_ptr<d::LogicalOperator> native_values(const Attrs &output,const Rows &rows,const cspark::NativeTaskIndexAllocator &allocate){
    d::vector<d::LogicalType> types;for(const auto &a:output)types.push_back(a->data_type());
    d::vector<d::vector<d::unique_ptr<d::Expression>>> expressions;
    for(const auto &row:rows){check(row.size()==output.size(),"native fixture row arity");d::vector<d::unique_ptr<d::Expression>> values;
        for(size_t i=0;i<row.size();++i){auto constant=d::make_uniq<d::BoundConstantExpression>(row[i]);constant->SetReturnType(types[i]);values.push_back(std::move(constant));}expressions.push_back(std::move(values));}
    auto result=d::make_uniq<d::LogicalExpressionGet>(allocate(),std::move(types),std::move(expressions));
    result->children.push_back(d::make_uniq<d::LogicalDummyScan>(allocate()));return result;
}

std::vector<std::string> execute_branch(Fixture &f,const Plan &logical,const Plan &leaf,const Rows &rows) {
    auto input_plan=std::make_shared<Input>(leaf->output());auto inputs=std::make_shared<Inputs>();inputs->bindings={{leaf,input_plan}};
    auto planner=std::make_shared<Planner>();planner->configured={inputs,std::make_shared<e::BasicOperators>()};auto prepared=e::exchange::EnsureRequirements().apply(planner->plan(logical).next());
    uint64_t next=1000;cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};int builds=0;
    cspark::NativeTaskInputBinding binding{input_plan,[&](d::Connection &,const auto &allocate){++builds;return native_values(leaf->output(),rows,allocate);}};
    auto native=cspark::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();check(builds==1,"one native branch Task builds source once");
    auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
    check(result->GetTypes().size()==1&&result->GetTypes()[0].EqualsIncludingCollation(logical->output()[0]->data_type()),"native scalar Task preserves output type");
    std::vector<std::string> values;for(size_t i=0;i<result->RowCount();++i)values.push_back(result->Collection().GetValue(0,i).ToString());return values;
}


Expr raw_case(Fixture &f,bool upper,Expr child){
    auto function=cspark::bind_native_callable(f.connection,"main",upper?"upper":"lower",{child->data_type(),child->type_annotations()});
    return std::make_shared<c::ApplyFunctionExpression>(function,c::Expression::Children{child});
}
Expr bound_case(Fixture &f,bool upper,Expr child){return cspark::bind_native_case_conversion(f.connection,upper?c::CaseConversionKind::Upper:c::CaseConversionKind::Lower,std::move(child));}
c::SimplifyCaseConversionExpressions rule(){return c::SimplifyCaseConversionExpressions(cspark::can_collapse_native_case_conversion);}
class SourceExecutor final:public c::RuleExecutor<c::LogicalPlan>{
protected:std::string name()const override{return "SourceSimplifyStringCaseConversion";}std::vector<Batch>batches()const override{return {{"Simplify CaseConversionExpressions",once,{std::make_shared<c::SimplifyCaseConversionExpressions>(cspark::can_collapse_native_case_conversion)}}};}
};
void source_shapes(Fixture &f){
    auto a=attr("text",true,d::LogicalType::VARCHAR);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});
    for(bool outer:{false,true})for(bool inner:{false,true}){
        auto nested=bound_case(f,outer,bound_case(f,inner,a));auto original=project(nested,leaf);auto actual=value(SourceExecutor().execute(original));
        if(outer==inner)check(actual->fast_equals(*bound_case(f,outer,a)),"source same-case structure collapses for trusted builtin");
        else check(actual==nested,"unknown Unicode cross-case input retains native composition");
        for(const auto &literal:c::Expression::Children{std::make_shared<c::Literal>(d::Value("aBc")),std::make_shared<c::Literal>(d::Value(d::LogicalType::VARCHAR))}){
            auto constant=bound_case(f,outer,bound_case(f,inner,literal));
            check(value(SourceExecutor().execute(project(constant,leaf)))->fast_equals(*bound_case(f,outer,literal)),"all four source branches activate with proven ASCII/NULL input");
        }
    }
    auto deep=bound_case(f,true,bound_case(f,true,bound_case(f,true,a)));
    check(value(rule().apply(project(deep,leaf)))->fast_equals(*bound_case(f,true,a)),"source upward traversal consumes nested same-case chain in one pass");
    auto lower=std::dynamic_pointer_cast<const c::Lower>(bound_case(f,false,a));lower->set_tag_value(c::Lower::FUNC_ALIAS,std::string("lcase"));check(lower->pretty_name()=="lcase","source Lower diagnostic function alias tag");
    auto upper=std::dynamic_pointer_cast<const c::Upper>(bound_case(f,true,a));check(upper->null_intolerant()&&upper->nullable()&&upper->deterministic()&&upper->tree_pattern_bits().contains_pattern(c::TreePattern::UPPER_OR_LOWER),"native Upper metadata and source pruning pattern");
    auto nonnull=attr("text",false,d::LogicalType::VARCHAR);check(!bound_case(f,true,nonnull)->nullable(),"builtin case conversion preserves non-NULL input");
    auto changed=std::dynamic_pointer_cast<const c::Upper>(upper->with_new_children({number(1)}));check(!changed->binding_matches_input()&&!changed->resolved(),"child rewrite invalidates native case signature");
    rejects([&]{rule().apply(nullptr);},"null SimplifyCaseConversionExpressions");
    rejects([&]{c::SimplifyCaseConversionExpressions().apply(project(bound_case(f,true,bound_case(f,true,a)),leaf));},"qualification service");
}
class Lookalike final:public c::NativeCaseConversionDefinition{
public:explicit Lookalike(std::shared_ptr<const c::NativeCaseConversionDefinition> base):base_(std::move(base)){}
    c::CaseConversionKind kind()const override{return base_->kind();}
    std::vector<c::AnnotatedType> input_types()const override{return base_->input_types();}
    const c::AnnotatedType &result_type()const override{return base_->result_type();}
    const std::string &debug_name()const override{return base_->debug_name();}
    bool deterministic()const override{return base_->deterministic();}bool throwable()const override{return base_->throwable();}
    bool null_intolerant()const override{return base_->null_intolerant();}bool preserves_non_null()const override{return base_->preserves_non_null();}
    bool equals(const c::NativeScalarFunction &other)const override{return this==&other;}size_t hash_code()const override{return base_->hash_code();}
private:const std::shared_ptr<const c::NativeCaseConversionDefinition> base_;
};
void definition_boundaries(Fixture &f){
    auto a=attr("text",true,d::LogicalType::VARCHAR);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});auto real=std::dynamic_pointer_cast<const c::Upper>(bound_case(f,true,a));
    auto fake=std::make_shared<c::Upper>(a,std::make_shared<Lookalike>(real->function()));auto fake_outer=std::make_shared<c::Upper>(fake,real->function());
    check(fake->resolved()&&fake->pretty_name()==real->pretty_name(),"lookalike copies all public metadata and source operator name");
    check(!cspark::can_collapse_native_case_conversion(*fake_outer,*fake),"public operator/name/facts cannot forge native builtin provider identity");
    rejects([&]{execute_branch(f,project(fake,leaf),leaf,Rows{{d::Value("abc")}});},"valid native definition provider");
    Expr frozen;{
        Fixture producer;frozen=bound_case(producer,true,a);
    }
    Fixture consumer;auto fresh=bound_case(consumer,true,a);check(frozen->fast_equals(*fresh),"private case definitions have stable structural identity across instances");
    check(execute_branch(consumer,project(frozen,leaf),leaf,Rows{{d::Value("Straße")},{d::Value(d::LogicalType::VARCHAR)}})==execute_branch(consumer,project(fresh,leaf),leaf,Rows{{d::Value("Straße")},{d::Value(d::LogicalType::VARCHAR)}}),"frozen native case definition executes after producer destruction");
    // Only this isolated user catalog is changed; the intrinsic binder remains system-qualified.
    consumer.connection.context->RunFunctionInTransaction([&]{
        auto replacement=d::LowerFun::GetFunction();replacement.SetName("upper");d::CreateScalarFunctionInfo info(std::move(replacement));info.SetSchema(d::Identifier("main"));info.internal=false;
        auto &catalog=d::Catalog::GetCatalog(*consumer.connection.context,"memory");d::MetaTransaction::Get(*consumer.connection.context).ModifyDatabase(catalog.GetAttached(),d::DatabaseModificationType::CREATE_CATALOG_ENTRY);catalog.CreateFunction(*consumer.connection.context,info);
    });
    auto oracle=consumer.connection.Query("SELECT memory.main.upper('AbC')");oracle->Complete();if(oracle->HasError())oracle->ThrowError();check(oracle->Collection().GetValue(0,0)==d::Value("abc"),"registered same-name case function really uses another native kernel");
    check(execute_branch(consumer,project(frozen,leaf),leaf,Rows{{d::Value("AbC")}})==std::vector<std::string>{"ABC"},"intrinsic scalar binder uses system catalog despite user same-name function");
    auto setting=consumer.connection.Query("SET dialect_compatibility_mode='spark'");check(!setting->HasError(),"consumer dialect fixture setup");
    rejects([&]{cspark::restore_native_case_conversion(consumer.connection,static_cast<const c::CaseConversionExpression &>(*frozen));},"binding environment changed");
}
void native_literals(Fixture &f){
    auto a=attr("text",true,d::LogicalType::VARCHAR);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});Rows rows{{d::Value("ignored")},{d::Value(d::LogicalType::VARCHAR)}};
    for(bool outer:{false,true})for(bool inner:{false,true})for(const auto &text:std::vector<d::Value>{d::Value("aBc"),d::Value("İıς"),d::Value(d::LogicalType::VARCHAR)}){
        auto literal=std::make_shared<c::Literal>(text);auto original=project(bound_case(f,outer,bound_case(f,inner,literal)),leaf);auto actual=SourceExecutor().execute(original);
        auto converted=std::dynamic_pointer_cast<const c::CaseConversionExpression>(value(actual));
        const bool safe=outer==inner||text.IsNull()||text.ToString()=="aBc";
        check((converted->child()==literal)==safe,"literal matrix distinguishes proven ASCII/NULL and unknown Unicode cross composition");
        check(execute_branch(f,original,leaf,rows)==execute_branch(f,actual,leaf,rows),"all source branches preserve native literal Task results");
    }
}
void native_rewrites(Fixture &f){
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::VARCHAR,d::LogicalType::VARCHAR_COLLATION("nocase")}){
        auto a=attr("text",true,type);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});Rows rows{{d::Value("İ")},{d::Value("ı")},{d::Value("ς")},{d::Value("Σ")},{d::Value("Straße")},{d::Value("aBc")},{d::Value("aBc")},{d::Value(type)}};
        for(bool outer:{false,true})for(bool inner:{false,true}){
            auto original=project(bound_case(f,outer,bound_case(f,inner,a)),leaf);auto optimized=SourceExecutor().execute(original);
            check((std::dynamic_pointer_cast<const c::CaseConversionExpression>(value(optimized))->child()==a)==(outer==inner),"native Task matrix checks whether the intended rewrite actually occurred");
            for(bool empty:{false,true})check(execute_branch(f,original,leaf,empty?Rows{}:rows)==execute_branch(f,optimized,leaf,empty?Rows{}:rows),"native case simplification preserves Unicode/collation/NULL/duplicates/empty Task values");
        }
    }
}
void unicode_probe(Fixture &f){
    auto a=attr("text",true,d::LogicalType::VARCHAR);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});
    Rows rows{{d::Value("İ")},{d::Value("ı")},{d::Value("ς")},{d::Value("σ")},{d::Value("Σ")},{d::Value("Straße")},{d::Value("Hello")},{d::Value(d::LogicalType::VARCHAR)}};
    for(bool outer:{false,true})for(bool inner:{false,true}){
        auto nested=project(raw_case(f,outer,raw_case(f,inner,a)),leaf),single=project(raw_case(f,outer,a),leaf);
        auto before=execute_branch(f,nested,leaf,rows),after=execute_branch(f,single,leaf,rows);
        check((before==after)==(outer==inner),"fixed native Unicode cross-case composition differs while same-case is idempotent");
    }
}
void all_unicode_probe(Fixture &f){
    auto a=attr("text",true,d::LogicalType::VARCHAR);auto leaf=std::make_shared<c::LocalRelation>(Attrs{a});
    for(bool upper:{false,true}){
        auto nested=bound_case(f,upper,bound_case(f,upper,a)),single=bound_case(f,upper,a);
        auto equality=f.compiler.bind_equality(std::make_shared<c::EqualNullSafe>(nested,single));
        auto logical=project(number(1),std::make_shared<c::Filter>(std::make_shared<c::Not>(equality),leaf));
        auto input_plan=std::make_shared<Input>(leaf->output());auto inputs=std::make_shared<Inputs>();inputs->bindings={{leaf,input_plan}};
        auto planner=std::make_shared<Planner>();planner->configured={inputs,std::make_shared<e::BasicOperators>()};auto prepared=e::exchange::EnsureRequirements().apply(planner->plan(logical).next());
        uint64_t next=1000;cspark::NativeTaskRegionOptions options;options.allocate_index=[&]{return d::TableIndex(next++);};
        cspark::NativeTaskInputBinding binding{input_plan,[&](d::Connection &connection,const auto &){
            // Engine-generated fixture covers every valid scalar value. Surrogate slots become ASCII space.
            auto statements=connection.ExtractStatements("SELECT chr((CASE WHEN i BETWEEN 55296 AND 57343 THEN 32 ELSE i END)::INTEGER) FROM range(0,1114112) t(i)");
            d::unique_ptr<d::LogicalOperator> input;
            connection.context->RunFunctionInTransaction([&]{d::Planner input_planner(*connection.context);input_planner.CreatePlan(std::move(statements.at(0)));input=std::move(input_planner.plan);});return input;}};
        auto native=cspark::compile_native_task_region(f.connection,prepared,{binding},options);native->ResolveOperatorTypes();auto result=f.connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(native)));result->Complete();if(result->HasError())result->ThrowError();
        check(result->RowCount()==0,"builtin same-case composition must be idempotent over all valid Unicode scalar values");
    }
}
} // namespace
int main(){try{Fixture f;unicode_probe(f);all_unicode_probe(f);source_shapes(f);native_rewrites(f);definition_boundaries(f);native_literals(f);std::cout<<"Native Unicode case conversion composition probe passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
