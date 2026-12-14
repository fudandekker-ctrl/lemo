#include "gtest_runner.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/null_down_propagation.hpp"
#include "lemo/catalyst/optimizer/null_propagation.hpp"
#include "lemo/catalyst/optimizer/simplify_conditionals.hpp"
#include "lemo/catalyst/optimizer/prune_filters.hpp"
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
#include <limits>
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
using NativeCapture=c::QualifiedNative<lemo::NativePlanningConnection>;
auto compiler_for(const NativeCapture &capture){return lemo::CatalystExpressionCompiler(*capture.get().get(),c::AttributeSeq({}));}
auto native_casts(const lemo::NativePlanningConnection &owner){auto access=c::CurrentAccess::get();return c::CastSupport::CastFactory::make(access,c::qualify_native(owner),[](e::PlanningOwnerAccess &,const NativeCapture &capture,Expr child,d::LogicalType target)->e::PlanningBorrow<const c::Cast>{return compiler_for(capture).bind_cast(planning_node<c::Cast>(child,target));});}
auto native_counts(const lemo::NativePlanningConnection &owner){auto access=c::CurrentAccess::get();c::NullPropagation::Bindings result;result.is_count=decltype(result.is_count)::make(access,std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const c::AggregateFunction &function)->bool{return lemo::native_count_role(function)==lemo::NativeCountRole::Arguments;});result.count=decltype(result.count)::make(access,c::qualify_native(owner),[](e::PlanningOwnerAccess &,const NativeCapture &capture,Expr child)->e::PlanningBorrow<const c::AggregateFunction>{return lemo::bind_native_count(*capture.get().get(),child);});return result;}
auto native_evaluator(const lemo::NativePlanningConnection &owner){auto access=c::CurrentAccess::get();return c::ConstantFolding::Evaluator::make(access,c::qualify_native(owner),[](e::PlanningOwnerAccess &,const NativeCapture &capture,const Expr &expression)->c::ConstantEvaluation{return compiler_for(capture).evaluate_for_folding(expression);});}
struct Fixture {
    d::DuckDB database{nullptr};lemo::NativePlanningConnection owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));d::Connection &connection=*owner.get();lemo::CatalystExpressionCompiler compiler{connection,c::AttributeSeq({})};
    e::PlanningBorrow<const c::AttributeReference>a=attr("a"),b=attr("b",false);Plan leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    auto casts(){return native_casts(owner);}
    auto counts(){return native_counts(owner);}
    auto rule(c::NullPropagation::Options options={}){return planning_node<c::NullPropagation>(casts(),counts(),options);}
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


class Unstable final:public c::UnaryExpression {
    struct GCArgs{PreparedOrigin origin;PreparedChildren children;};friend struct c::NodeFactory<Unstable>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,Expr input){return {capture_origin(),prepare_children(access,{input})};}
public:
    Unstable(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:UnaryExpression(access,std::move(args.origin),std::move(args.children)){}
    bool deterministic()const override{return false;}d::LogicalType data_type()const override{return child()->data_type();}
    std::string node_name()const override{return "VolatileFixture";}std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return {};}JsonFields json_fields()const override{return {};}
protected:
    Ptr copy_with_children(Children children)const override{return planning_node<Unstable>(children.at(0));}bool same_parameters(const c::Expression &)const override{return true;}size_t parameter_hash()const override{return 0;}
};
class SourceExecutor final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{std::tuple<NativeCapture> fields;};friend struct c::NodeFactory<SourceExecutor>;
    static GCArgs prepare(e::PlanningOwnerAccess &,Fixture &fixture){return {{c::qualify_native(fixture.owner)}};}
public:
    SourceExecutor(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "SourceNullDownBatch";}
    std::vector<Batch>batches()const override{auto access=c::CurrentAccess::get();const auto &capture=fields_.get<0>();auto equality=c::SimplifyConditionals::EqualityFactory::make(access,capture,[](e::PlanningOwnerAccess &,const NativeCapture &value,const Expr &l,const Expr &r)->e::PlanningBorrow<const c::EqualNullSafe>{return planning_cast<const c::EqualNullSafe>(compiler_for(value).bind_equality(planning_node<c::EqualNullSafe>(l,r)));});
        return {{"AnalysisNodes",once,{planning_node<c::EliminateSubqueryAliases>()}},{"Null Down Propagation",fixed_point(50),{planning_node<c::NullPropagation>(native_casts(capture.get()),native_counts(capture.get())),planning_node<c::NullDownPropagation>(),planning_node<c::ConstantFolding>(native_evaluator(capture.get())),planning_node<c::SimplifyConditionals>(equality),planning_node<c::BooleanSimplification>(),planning_node<c::PruneFilters>()}}};
    }
private:c::PlanningFields<NativeCapture> fields_;
};
Expr comparison(Fixture &f,Expr a,Expr b,int kind){
    e::PlanningBorrow<const c::BinaryComparison> expression;
    if(kind==0)expression=planning_node<c::GreaterThan>(a,b);
    if(kind==1)expression=planning_node<c::GreaterThanOrEqual>(a,b);
    if(kind==2)expression=planning_node<c::LessThan>(a,b);
    if(kind==3)expression=planning_node<c::LessThanOrEqual>(a,b);
    return f.compiler.bind_comparison(expression);
}
Expr null_check(Expr expression,bool positive){return positive?Expr(planning_node<c::IsNull>(expression)):Expr(planning_node<c::IsNotNull>(expression));}
Expr expected(Expr a,Expr b,bool positive){return positive?Expr(planning_node<c::Or>(null_check(a,true),null_check(b,true))):Expr(planning_node<c::And>(null_check(a,false),null_check(b,false)));}
void shapes(Fixture &f){
    auto rule=planning_node<c::NullDownPropagation>();
    auto a=attr("x"),b=attr("y"),flag=attr("flag",true,d::LogicalType::BOOLEAN);
    auto leaf=planning_node<c::LocalRelation>(Attrs{a,b,flag});
    for(bool positive:{false,true}){
        auto not_expr=planning_node<c::Not>(flag);
        check(value(rule->apply(project(null_check(not_expr,positive),leaf)))->fast_equals(*null_check(flag,positive)),"Not null-check propagation");
        auto nested=planning_node<c::Not>(planning_node<c::Not>(flag));
        auto once=rule->apply(project(null_check(nested,positive),leaf));
        check(value(once)->fast_equals(*null_check(nested->child(),positive)),"downward traversal does not reapply rule to the replaced root");
        check(value(rule->apply(once))->fast_equals(*null_check(flag,positive)),"next pass removes remaining Not");
        for(int kind=0;kind<4;++kind){
            auto input=null_check(comparison(f,a,b,kind),positive),answer=expected(a,b,positive);
            auto bound=planning_cast<const c::BinaryComparison>(comparison(f,a,b,kind));
            auto facts=*bound->native_binding();facts.non_null_inputs_produce_non_null=false;auto unproved=bound->with_native_binding(facts);
            check(!bound->fast_equals(*unproved)&&bound->hash_code()!=unproved->hash_code(),"reverse nullability proof participates in immutable comparison identity");
            auto conservative=project(null_check(unproved,positive),leaf);check(rule->apply(conservative)==conservative,"missing native proof preserves legal unsplit expression");
            check(value(rule->apply(project(input,leaf)))->fast_equals(*answer),"four ordering comparisons preserve ordered left reduction");
            auto filter=planning_node<c::Filter>(input,leaf);auto optimized=planning_cast<const c::Filter>(planning_node<SourceExecutor>(f)->execute(filter));
            check(optimized&&optimized->condition()->fast_equals(*answer),"source six-rule batch preserves expected source filter shape");
        }
        for(const auto &unsupported:std::vector<Expr>{f.compiler.bind_equality(planning_node<c::EqualTo>(a,b)),f.compiler.bind_equality(planning_node<c::EqualNullSafe>(a,b)),f.compiler.bind_cast(planning_node<c::Cast>(a,d::LogicalType::BIGINT)),planning_node<c::Coalesce>(c::Expression::Children{a,b}),planning_node<c::GreaterThan>(a,b)}){
            auto original=project(null_check(unsupported,positive),leaf);check(rule->apply(original)==original,"equality/cast/coalesce/unbound ordering excluded");
        }
        auto failing=f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")),d::LogicalType::INTEGER));
        auto original=project(null_check(comparison(f,a,failing,0),positive),leaf);
        check(rule->apply(original)==original,"splitting comparison cannot skip throwable later operand");
        auto volatile_boolean=planning_node<Unstable>(c::Literal::true_literal());
        auto not_volatile=planning_node<c::Not>(volatile_boolean);
        check(value(rule->apply(project(null_check(not_volatile,positive),leaf)))->fast_equals(*null_check(volatile_boolean,positive)),"unary Not preserves exactly one volatile operand occurrence");
        auto volatile_integer=planning_node<Unstable>(a);
        auto no_split=project(null_check(comparison(f,volatile_integer,b,0),positive),leaf);
        check(rule->apply(no_split)==no_split,"binary non-deterministic inputs cannot become short circuit");
        auto assertion=planning_node<c::AssertNotNull>(flag);
        check(value(rule->apply(project(null_check(planning_node<c::Not>(assertion),positive),leaf)))->fast_equals(*null_check(assertion,positive)),"unary Not retains throwable child");
    }
    auto unchanged=project(flag,leaf);check(rule->apply(unchanged)==unchanged,"NULL_CHECK pruning bypasses unrelated trees");
    rejects([&]{rule->apply(nullptr);},"null NullDownPropagation");
}
void union_counterexample(Fixture &f){
    d::child_list_t<d::LogicalType> members{{"a",d::LogicalType::INTEGER}};
    auto type=d::LogicalType::UNION(members);auto a=attr("u",true,type),b=attr("v",true,type);auto leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    Rows rows{{d::Value::UNION(members,0,d::Value(d::LogicalType::INTEGER)),d::Value::UNION(members,0,d::Value::INTEGER(1))}};
    auto input=project(null_check(comparison(f,a,b,0),true),leaf),split=project(expected(a,b,true),leaf);
    check(execute_branch(f,input,leaf,rows)!=execute_branch(f,split,leaf,rows),"top-level UNION active-member NULL disproves reverse nullability implication");
    check(planning_node<c::NullDownPropagation>()->apply(input)==input,"native UNION cannot use the reverse NULL implication rewrite");
    auto comparison_node=planning_cast<const c::BinaryComparison>(comparison(f,a,b,0));
    check(comparison_node->null_intolerant()&&!comparison_node->native_binding()->non_null_inputs_produce_non_null,"NULL propagation and reverse NULL implication are independent facts");
}
void nested_and_collation(Fixture &f){
    auto struct_type=d::LogicalType::STRUCT({{"v",d::LogicalType::INTEGER}});
    auto list_type=d::LogicalType::LIST(d::LogicalType::INTEGER);
    for(const auto &type:std::vector<d::LogicalType>{struct_type,list_type,d::LogicalType::VARCHAR_COLLATION("nocase")}){
        auto a=attr("x",true,type),b=attr("y",true,type);auto leaf=planning_node<c::LocalRelation>(Attrs{a,b});
        std::vector<d::Value> values{d::Value(type)};
        if(type.id()==d::LogicalTypeId::STRUCT){values.push_back(d::Value::STRUCT(struct_type,{d::Value(d::LogicalType::INTEGER)}));values.push_back(d::Value::STRUCT(struct_type,{d::Value::INTEGER(1)}));}
        else if(type.id()==d::LogicalTypeId::LIST){values.push_back(d::Value::LIST(d::LogicalType::INTEGER,{d::Value(d::LogicalType::INTEGER)}));values.push_back(d::Value::LIST(d::LogicalType::INTEGER,{d::Value::INTEGER(1)}));}
        else{values.push_back(d::Value("A"));values.push_back(d::Value("a"));}
        Rows rows;for(const auto &left:values)for(const auto &right:values)rows.push_back({left,right});
        for(bool positive:{false,true}){
            auto bound=planning_cast<const c::BinaryComparison>(comparison(f,a,b,0));auto original=project(null_check(bound,positive),leaf);auto actual=planning_node<c::NullDownPropagation>()->apply(original);
            if(type.id()==d::LogicalTypeId::VARCHAR)check(!bound->native_binding()->non_null_inputs_produce_non_null&&actual==original,"unproved collation transformation retains comparison");
            else check(bound->native_binding()->non_null_inputs_produce_non_null&&actual!=original,"native container top-level validity proof enables split");
            check(execute_branch(f,original,leaf,rows)==execute_branch(f,actual,leaf,rows),"nested-member NULL/collated values preserve native Task results");
        }
    }
}
void default_collation(){
    d::DuckDB database(nullptr);
    d::Connection connection(database);
    auto set = connection.Query("SET default_collation='nocase'");
    check(!set->HasError(),"default collation fixture setup");
    lemo::CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));
    auto a=attr("x",true,d::LogicalType::VARCHAR),b=attr("y",true,d::LogicalType::VARCHAR);auto leaf=planning_node<c::LocalRelation>(Attrs{a,b});
    auto bound=compiler.bind_comparison(planning_node<c::GreaterThan>(a,b));
    check(!bound->native_binding()->non_null_inputs_produce_non_null,"actual binding detects default collation even when type has no collation");
    auto original=project(null_check(bound,true),leaf);check(planning_node<c::NullDownPropagation>()->apply(original)==original,"unknown session collation retains native comparison");
}
void native_errors(Fixture &f){
    auto a=attr("x"),text=attr("text",true,d::LogicalType::VARCHAR);auto leaf=planning_node<c::LocalRelation>(Attrs{a,text});
    auto cast=f.compiler.bind_cast(planning_node<c::Cast>(text,d::LogicalType::INTEGER));
    auto predicate=null_check(comparison(f,a,cast,0),true);
    auto original=planning_node<c::Filter>(predicate,leaf);
    auto optimized=planning_node<c::NullDownPropagation>()->apply(original);
    check(optimized==original,"throwable FILTER comparison stays intact");
    Rows rows{{d::Value(d::LogicalType::INTEGER),d::Value("bad")}};
    for(const auto &plan:std::vector<Plan>{original,optimized}){
        rejects([&]{execute_branch(f,project(number(1),plan),leaf,rows);},"Could not convert");
    }
}
void native_cases(Fixture &f){
    auto rule=planning_node<c::NullDownPropagation>();
    for(const auto &type:std::vector<d::LogicalType>{d::LogicalType::INTEGER,d::LogicalType::DOUBLE}){
        auto a=attr("x",true,type),b=attr("y",true,type);auto leaf=planning_node<c::LocalRelation>(Attrs{a,b});Rows rows;
        std::vector<d::Value> values{d::Value(type),d::Value::INTEGER(-1).DefaultCastAs(type),d::Value::INTEGER(0).DefaultCastAs(type),d::Value::INTEGER(1).DefaultCastAs(type)};
        if(type==d::LogicalType::DOUBLE){values.push_back(d::Value::DOUBLE(std::numeric_limits<double>::quiet_NaN()));values.push_back(d::Value::DOUBLE(std::numeric_limits<double>::infinity()));values.push_back(d::Value::DOUBLE(-0.0));}
        for(const auto &left:values)for(const auto &right:values)rows.push_back({left,right});
        for(int kind=0;kind<4;++kind)for(bool positive:{false,true}){
            auto input=project(null_check(comparison(f,a,b,kind),positive),leaf);auto actual=rule->apply(input);auto answer=project(expected(a,b,positive),leaf);
            check(value(actual)->fast_equals(*value(answer)),"native matrix actually consumes transformed shape");
            auto actual_values=execute_branch(f,actual,leaf,rows);
            std::vector<std::string> truth;
            for(const auto &row:rows){const bool any_null=row[0].IsNull()||row[1].IsNull();truth.push_back((positive?any_null:!any_null)?"true":"false");}
            check(actual_values==truth,"NULL-check results match independent input-validity truth table");
            check(execute_branch(f,input,leaf,rows)==actual_values&&actual_values==execute_branch(f,answer,leaf,rows),"native ordering NULL/NaN/infinity/signed-zero Task equivalence");
            auto input_filter=project(number(1),planning_node<c::Filter>(value(input),leaf));
            auto output_filter=project(number(1),planning_node<c::Filter>(value(actual),leaf));
            const std::vector<std::string> selected(static_cast<size_t>(std::count(truth.begin(),truth.end(),"true")),"1");
            const auto selected_values=execute_branch(f,output_filter,leaf,rows);
            check(selected_values==selected,"FILTER output matches independent NULL-validity selection count");
            check(execute_branch(f,input_filter,leaf,rows)==selected_values,"native FILTER selection preserves NULL-check truth cardinality");
        }
    }
    auto flag=attr("flag",true,d::LogicalType::BOOLEAN);auto leaf=planning_node<c::LocalRelation>(Attrs{flag});Rows rows{{d::Value(d::LogicalType::BOOLEAN)},{d::Value::BOOLEAN(false)},{d::Value::BOOLEAN(true)},{d::Value::BOOLEAN(true)}};
    for(bool positive:{false,true}){
        auto input=project(null_check(planning_node<c::Not>(flag),positive),leaf);auto actual=rule->apply(input);
        const std::vector<std::string> truth=positive?std::vector<std::string>{"true","false","false","false"}:std::vector<std::string>{"false","true","true","true"};
        check(execute_branch(f,input,leaf,rows)==truth&&execute_branch(f,actual,leaf,rows)==truth,"native unary NULL Boolean Tasks match fixed truth values");
    }
}
} // namespace

TEST(CatalystNullDownPropagation, Shapes) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        shapes(f);
    });
}

TEST(CatalystNullDownPropagation, NativeCases) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_cases(f);
    });
}

TEST(CatalystNullDownPropagation, NativeErrors) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        native_errors(f);
    });
}

TEST(CatalystNullDownPropagation, UnionCounterexample) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        union_counterexample(f);
    });
}

TEST(CatalystNullDownPropagation, NestedAndCollation) {
    lemo::test::physical::owner_run([] {
        Fixture f;
        nested_and_collation(f);
    });
}

TEST(CatalystNullDownPropagation, DefaultCollation) {
    lemo::test::physical::owner_run([] {
        default_collation();
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
