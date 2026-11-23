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
void scalar_shapes(Fixture &f){
    auto rule=f.rule();
    check(value(rule.apply(project(std::make_shared<c::IsNull>(f.b),f.leaf)))->fast_equals(*c::Literal::false_literal()),"nonnullable IsNull becomes false");
    check(value(rule.apply(project(std::make_shared<c::IsNotNull>(f.b),f.leaf)))->fast_equals(*c::Literal::true_literal()),"nonnullable IsNotNull becomes true");
    for(bool left:{false,true}){auto comparison=f.compiler.bind_equality(std::make_shared<c::EqualNullSafe>(left?null():Expr(f.a),left?Expr(f.a):null()));
        check(value(rule.apply(project(comparison,f.leaf)))->fast_equals(*std::make_shared<c::IsNull>(f.a)),"NULL-safe equality uses IsNull on either non-NULL-literal side");}
    auto assertion=std::make_shared<c::AssertNotNull>(f.b);check(value(rule.apply(project(assertion,f.leaf)))==f.b,"nonnullable child removes AssertNotNull");
    auto fallible=std::make_shared<c::AssertNotNull>(f.a);auto check_null=project(std::make_shared<c::IsNull>(fallible),f.leaf);
    check(rule.apply(check_null)==check_null,"native assertion error cannot disappear through nullable=false");
    auto coalesce=std::make_shared<c::Coalesce>(c::Expression::Children{null(),f.a,null(),f.b,number(9)});
    auto pruned=std::dynamic_pointer_cast<const c::Coalesce>(value(rule.apply(project(coalesce,f.leaf))));check(pruned&&pruned->children()==c::Expression::Children{f.a,f.b},"Coalesce removes only literal NULLs then truncates after first nonnullable child");
    auto first=std::make_shared<c::Coalesce>(c::Expression::Children{f.b,f.a});auto once=value(rule.apply(project(first,f.leaf)));
    check(dynamic_cast<const c::Coalesce *>(once.get())&&once->children()==c::Expression::Children{f.b},"source first pass retains a one-child Coalesce after truncation");
    check(value(rule.apply(project(once,f.leaf)))==f.b,"next pass removes single-child Coalesce");
    check(value(rule.apply(project(std::make_shared<c::Coalesce>(c::Expression::Children{null(),null()}),f.leaf)))->fast_equals(*null()),"all literal NULL Coalesce preserves type");
    auto nested_type=d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER}});auto annotations=c::TypeAnnotations::struct_type(nested_type,{{"x",d::LogicalType::INTEGER,false,{}, {}}});
    auto typed=std::make_shared<c::Literal>(d::Value(nested_type),annotations);auto nested=value(rule.apply(project(std::make_shared<c::Coalesce>(c::Expression::Children{typed}),f.leaf)));
    check(nested->data_type()==nested_type&&c::same_type_annotations(nested->type_annotations(),annotations),"nested NULL keeps planning attachments");
    auto cast=f.compiler.bind_cast(std::make_shared<c::Cast>(null(),d::LogicalType::BIGINT));check(dynamic_cast<const c::Literal *>(value(rule.apply(project(cast,f.leaf))).get()),"native null-intolerant Cast returns typed NULL");
    auto raw=std::make_shared<c::EqualTo>(null(),f.a);check(value(rule.apply(project(raw,f.leaf)))==raw,"unbound comparison cannot invent null-intolerance");
}
void count_and_window(Fixture &f){
    auto rule=f.rule();auto nullable=cspark::bind_native_count(f.connection,f.a),nonnull=cspark::bind_native_count(f.connection,f.b),all_null=cspark::bind_native_count(f.connection,null()),star=cspark::bind_native_count_star(f.connection);
    for(auto mode:{c::AggregateMode::Partial,c::AggregateMode::PartialMerge,c::AggregateMode::Final,c::AggregateMode::Complete}){
        auto id=c::ExprId::new_expr_id();auto original=std::make_shared<c::AggregateExpression>(nonnull,mode,false,c::Literal::false_literal(),id);
        auto updated=std::dynamic_pointer_cast<const c::AggregateExpression>(value(rule.apply(project(original,f.leaf))));
        check(updated&&updated->mode()==mode&&updated->result_id()==id&&!updated->is_distinct()&&updated->filter()==original->filter(),"Count(1) preserves AggregateExpression mode/filter/result identity");
        auto count=std::dynamic_pointer_cast<const c::NativeAggregateFunction>(updated->aggregate_function());check(count&&cspark::native_count_role(*count)==cspark::NativeCountRole::Arguments&&count->children()[0]->fast_equals(*number(1)),"Count(1) uses verified newly bound native computation");
    }
    auto unchanged=nullable->to_aggregate_expression();check(value(rule.apply(project(unchanged,f.leaf)))==unchanged,"nullable Count is not Count(1)");
    auto distinct=nonnull->to_aggregate_expression(true);check(value(rule.apply(project(distinct,f.leaf)))==distinct,"distinct Count does not become Count(1)");
    auto zero=value(rule.apply(project(all_null->to_aggregate_expression(true),f.leaf)));auto conversion=std::dynamic_pointer_cast<const c::Cast>(zero);
    check(conversion&&conversion->binding_matches_input()&&f.compiler.evaluate_constant(zero).GetValue<int64_t>()==0,"all-NULL Count including DISTINCT folds to real native cast zero");
    auto star_expr=star->to_aggregate_expression();check(value(rule.apply(project(star_expr,f.leaf)))==star_expr,"native CountStar is never source Count(empty)");
    auto frame=std::make_shared<c::SpecifiedWindowFrame>(c::RowFrame,std::make_shared<c::UnboundedPreceding>(),std::make_shared<c::UnboundedFollowing>());
    auto spec=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{},frame);
    auto window=std::make_shared<c::WindowExpression>(all_null->to_aggregate_expression(),spec);auto window_zero=value(rule.apply(project(window,f.leaf)));
    check(dynamic_cast<const c::Cast *>(window_zero.get())&&f.compiler.evaluate_constant(window_zero).GetValue<int64_t>()==0,"one upward pass removes Count(NULL) Window after Count becomes Cast(0L)");
    auto failing_filter=std::make_shared<c::AssertNotNull>(literal(d::Value(d::LogicalType::BOOLEAN)));
    auto filtered=all_null->to_aggregate_expression(false,failing_filter);
    check(value(rule.apply(project(filtered,f.leaf)))==filtered,"Count(NULL) cannot discard a throwable FILTER");
    auto failing_spec=std::make_shared<c::WindowSpecDefinition>(c::Expression::Children{std::make_shared<c::AssertNotNull>(f.a)},c::SortOrder::Ordering{},frame);
    auto failing_window=std::make_shared<c::WindowExpression>(f.compiler.bind_cast(std::make_shared<c::Cast>(literal(d::Value::BIGINT(0)),d::LogicalType::BIGINT)),failing_spec);
    check(value(rule.apply(project(failing_window,f.leaf)))==failing_window,"zero Window cannot discard throwable partition specification");
    auto int_zero=f.compiler.bind_cast(std::make_shared<c::Cast>(number(0),d::LogicalType::BIGINT));auto guarded=project(std::make_shared<c::WindowExpression>(int_zero,spec),f.leaf);check(rule.apply(guarded)==guarded,"window pattern does not widen 0L to arbitrary numeric zero");
    rejects([&]{c::NullPropagation().apply(project(all_null->to_aggregate_expression(),f.leaf));},"Count identity adapter");
    rejects([&]{c::NullPropagation({},f.counts()).apply(project(all_null->to_aggregate_expression(),f.leaf));},"Cast binding is not configured");
    auto bad=f.counts();bad.count=[&](Expr child){return cspark::bind_native_max(f.connection,child);};rejects([&]{c::NullPropagation(f.casts(),bad).apply(project(nonnull->to_aggregate_expression(),f.leaf));},"incompatible descriptor");
    auto assert_arg=std::make_shared<c::AssertNotNull>(f.a);auto fallible=cspark::bind_native_count(f.connection,assert_arg)->to_aggregate_expression();check(value(rule.apply(project(fallible,f.leaf)))==fallible,"Count(1) cannot erase a possibly failing assertion argument");
}
class InExecutor final:public c::RuleExecutor<c::LogicalPlan>{
public:
    InExecutor(Fixture &fixture,bool legacy):f_(fixture),legacy_(legacy){}
protected:
    std::string name()const override{return "SourceOptimizeInBatch";}
    std::vector<Batch> batches()const override{
        c::NullPropagation::Options options;options.legacy_null_in_empty_behavior=legacy_;
        c::OptimizeIn::Bindings in{
            [&](const Expr &l,const Expr &r){return std::dynamic_pointer_cast<const c::EqualTo>(f_.compiler.bind_equality(std::make_shared<c::EqualTo>(l,r)));},
            [&](const auto &node){return f_.compiler.bind_in(node);},
            [&](const auto &node){return f_.compiler.bind_in_set(node);}};
        return {{"EliminateSubqueryAliases",once,{std::make_shared<c::EliminateSubqueryAliases>()}},
            {"ConstantFolding",fixed_point(10),{
                std::make_shared<c::NullPropagation>(f_.casts(),f_.counts(),options),
                std::make_shared<c::ConstantFolding>([&](const Expr &expression){return f_.compiler.evaluate_for_folding(expression);}),
                std::make_shared<c::BooleanSimplification>(),std::make_shared<c::OptimizeIn>(10,in)}}};
    }
private:Fixture &f_;bool legacy_;
};
void source_in_batch(Fixture &f){
    for(bool legacy:{false,true})for(bool empty:{false,true}){
        auto in=f.compiler.bind_in(std::make_shared<c::In>(null(),empty?c::Expression::Children{}:c::Expression::Children{number(1)},legacy));
        auto result=value(InExecutor(f,legacy).execute(project(in,f.leaf)));
        check(result->fast_equals(*(empty&&!legacy?Expr(c::Literal::false_literal()):Expr(std::make_shared<c::Literal>(d::Value(d::LogicalType::BOOLEAN))))),"source four-rule IN batch converges for NULL/empty/legacy matrix");
    }
    auto in=f.compiler.bind_in(std::make_shared<c::In>(f.a,c::Expression::Children{number(1),number(1)},false));
    auto result=value(InExecutor(f,false).execute(project(in,f.leaf)));
    check(dynamic_cast<const c::EqualTo *>(result.get())&&result->resolved(),"source IN batch deduplicates and rebinds singleton equality");
}
void in_shapes(Fixture &f){
    for(bool ansi:{false,true})for(const auto explicit_legacy:std::vector<std::optional<bool>>{{},false,true}){
        c::NullPropagation::Options options;options.ansi_enabled=ansi;options.legacy_null_in_empty_behavior=explicit_legacy;auto rule=f.rule(options);bool legacy=explicit_legacy.value_or(!ansi);
        for(bool empty:{false,true}){auto in=f.compiler.bind_in(std::make_shared<c::In>(null(),empty?c::Expression::Children{}:c::Expression::Children{number(1)},legacy));auto result=value(rule.apply(project(in,f.leaf)));
            check(result->fast_equals(*(empty&&!legacy?Expr(c::Literal::false_literal()):Expr(std::make_shared<c::Literal>(d::Value(d::LogicalType::BOOLEAN))))),"query ANSI/default/explicit legacy NULL-IN matrix");}
    }
    auto in=f.compiler.bind_in(std::make_shared<c::In>(f.a,c::Expression::Children{},false));auto no_signal=project(in,f.leaf);check(f.rule().apply(no_signal)==no_signal,"source exact pruning does not independently add IN pattern");
    auto mismatch=f.compiler.bind_in(std::make_shared<c::In>(null(),c::Expression::Children{},true));rejects([&]{f.rule().apply(project(mismatch,f.leaf));},"configuration differ");
    auto inner=std::make_shared<c::LocalRelation>(Attrs{attr("v")});auto hint=std::make_shared<c::HintInfo>(c::HintInfo{c::BROADCAST});
    auto q=std::make_shared<c::ListQuery>(inner,c::Expression::Children{f.a},c::ExprId::new_expr_id(),1,c::Expression::Children{},hint);
    auto predicate=f.compiler.bind_in_subquery(std::make_shared<c::InSubquery>(c::Expression::Children{null()},q));
    auto result=std::dynamic_pointer_cast<const c::If>(value(f.rule().apply(project(predicate,f.leaf))));auto exists=std::dynamic_pointer_cast<const c::Exists>(result->predicate());
    check(exists&&exists->plan()==inner&&exists->outer_attrs().empty()&&exists->join_cond().empty()&&!exists->hint(),"new IN subquery rule constructs fresh Exists(plan) without copying outer attrs/hint");
    check(dynamic_cast<const c::Literal *>(result->true_value().get())&&result->true_value()->nullable()&&result->false_value()->fast_equals(*c::Literal::false_literal()),"NULL IN subquery distinguishes empty result via conditional NULL/false");
    auto correlated=std::make_shared<c::ListQuery>(inner,c::Expression::Children{},c::ExprId::new_expr_id(),1,c::Expression::Children{c::Literal::true_literal()});
    auto protected_in=f.compiler.bind_in_subquery(std::make_shared<c::InSubquery>(c::Expression::Children{null()},correlated));auto protected_plan=project(protected_in,f.leaf);check(f.rule().apply(protected_plan)==protected_plan,"new behavior keeps IN subquery with join conditions");
    // Rule ineffectiveness is query-scoped, so a different SQLConf snapshot needs a fresh tree.
    auto legacy_query=std::make_shared<c::ListQuery>(inner,c::Expression::Children{},c::ExprId::new_expr_id(),1,c::Expression::Children{c::Literal::true_literal()});
    auto legacy_in=f.compiler.bind_in_subquery(std::make_shared<c::InSubquery>(c::Expression::Children{null()},legacy_query));
    c::NullPropagation::Options legacy;legacy.legacy_null_in_empty_behavior=true;auto legacy_result=value(f.rule(legacy).apply(project(legacy_in,f.leaf)));
    check(legacy_result->nullable()&&dynamic_cast<const c::Literal *>(legacy_result.get()),"legacy NULL IN subquery folds before join-condition guard");
}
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

auto execute_grouped(d::Connection &con,const std::shared_ptr<const c::Aggregate> &plan,const std::string &input_sql) {
    const auto extracted=c::PhysicalAggregation::unapply(plan);
    d::unique_ptr<d::LogicalOperator> input;
    auto statements=con.ExtractStatements(input_sql);
    con.context->RunFunctionInTransaction([&]{ d::Planner planner(*con.context); planner.CreatePlan(std::move(statements.at(0))); input=std::move(planner.plan); });
    const auto bindings=input->GetColumnBindings();
    cspark::CatalystExpressionCompiler compiler(con,c::AttributeSeq(plan->child()->output()));
    const auto columns=[&](d::unique_ptr<d::Expression> expression,const auto &layout) {
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &ref,auto &node){
            node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),layout.at(ref.Index()));
        }); return expression;
    };
    d::vector<d::unique_ptr<d::Expression>> calls;
    c::LogicalPlan::Attributes output_attributes;
    for(const auto &group:extracted->grouping_expressions) output_attributes.push_back(group->to_attribute());
    for(const auto &aggregate:extracted->aggregate_expressions) {
        auto function=std::dynamic_pointer_cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());
        check(bool(function),"group fixture requires real native aggregate definitions");
        d::unique_ptr<d::Expression> call=cspark::restore_native_aggregate_function(con,*function);
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(call,[&](auto &ref,auto &node){
            node=compiler.compile(function->children().at(ref.Index()));
        });
        if (aggregate->filter()) call->Cast<d::BoundAggregateExpression>().GetFilterMutable()=compiler.compile(*aggregate->filter());
        calls.push_back(columns(std::move(call),bindings)); output_attributes.push_back(aggregate->result_attribute());
    }
    auto grouped=d::make_uniq<d::LogicalAggregate>(d::TableIndex(210),d::TableIndex(211),std::move(calls));
    for(const auto &group:extracted->grouping_expressions) grouped->groups.push_back(columns(compiler.compile(group),bindings));
    grouped->children.push_back(std::move(input)); const auto result_bindings=grouped->GetColumnBindings();
    cspark::CatalystExpressionCompiler results(con,c::AttributeSeq(output_attributes));
    d::vector<d::unique_ptr<d::Expression>> projections;
    for(const auto &output:extracted->result_expressions) projections.push_back(columns(results.compile(output),result_bindings));
    auto root=d::make_uniq<d::LogicalProjection>(d::TableIndex(212),std::move(projections)); root->children.push_back(std::move(grouped));
    root->ResolveOperatorTypes(); auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root))); result->Complete();
    if(result->HasError()) result->ThrowError(); return result;
}

void native_scalars(Fixture &f){
    auto rule=f.rule();const Rows rows{{d::Value(d::LogicalType::INTEGER),1},{2,3},{2,3},{4,5}};
    std::vector<Expr> expressions{std::make_shared<c::IsNull>(f.b),std::make_shared<c::IsNotNull>(f.b),std::make_shared<c::Coalesce>(c::Expression::Children{null(),f.a,null(),f.b,number(8)}),
        f.compiler.bind_equality(std::make_shared<c::EqualNullSafe>(null(),f.a)),f.compiler.bind_comparison(std::make_shared<c::GreaterThan>(f.a,null())),std::make_shared<c::Not>(literal(d::Value(d::LogicalType::BOOLEAN)))};
    for(const auto &expression:expressions){auto original=project(expression,f.leaf);auto result=rule.apply(original);check(execute_branch(f,original,f.leaf,rows)==execute_branch(f,result,f.leaf,rows),"NullPropagation changed complete native scalar Task NULL/duplicate values");}
    for(bool legacy:{false,true}){c::NullPropagation::Options options;options.legacy_null_in_empty_behavior=legacy;for(bool empty:{false,true}){
        auto in=f.compiler.bind_in(std::make_shared<c::In>(null(),empty?c::Expression::Children{}:c::Expression::Children{f.a},legacy));auto original=project(in,f.leaf);
        check(execute_branch(f,original,f.leaf,rows)==execute_branch(f,f.rule(options).apply(original),f.leaf,rows),"native IN NULL/empty legacy values differ");}}
}
void native_aggregates(Fixture &f){
    auto g=attr("g"),v=attr("v",false);auto leaf=std::make_shared<c::LocalRelation>(Attrs{g,v});
    auto count_null=cspark::bind_native_count(f.connection,null())->to_aggregate_expression();auto count_value=cspark::bind_native_count(f.connection,v)->to_aggregate_expression();auto star=cspark::bind_native_count_star(f.connection)->to_aggregate_expression();
    for(bool grouped:{false,true})for(const auto &count:std::vector<Expr>{count_null,count_value,star}){
        c::Aggregate::AggregateList outputs;if(grouped)outputs.push_back(g);outputs.push_back(std::make_shared<c::Alias>(count,"n"));
        auto original=std::make_shared<c::Aggregate>(grouped?c::Expression::Children{g}:c::Expression::Children{},outputs,leaf);
        auto optimized=std::dynamic_pointer_cast<const c::Aggregate>(f.rule().apply(original));
        for(bool empty:{false,true}){auto input=std::string("SELECT * FROM (VALUES (0::INTEGER,1::INTEGER),(0,2),(1,3),(1,3)) t(g,v)")+(empty?" WHERE false":"");
            auto before=execute_grouped(f.connection,original,input),after=execute_grouped(f.connection,optimized,input);check(before->RowCount()==after->RowCount()&&before->ColumnCount()==after->ColumnCount(),"native aggregate NULL rewrite changed cardinality on empty/nonempty input");
            check(before->GetTypes()==after->GetTypes(),"native aggregate rewrite changed output types");
            std::vector<bool> matched(after->RowCount(),false);
            for(size_t row=0;row<before->RowCount();++row){
                bool found=false;
                for(size_t candidate=0;candidate<after->RowCount();++candidate){
                    if(matched[candidate])continue;
                    bool equal=true;
                    for(size_t col=0;col<before->ColumnCount();++col)
                        equal=equal&&d::Value::NotDistinctFrom(before->Collection().GetValue(col,row),after->Collection().GetValue(col,candidate));
                    if(equal){matched[candidate]=true;found=true;break;}
                }
                check(found,"native aggregate NULL rewrite changed result multiset");
            }
        }
    }
}
} // namespace
int main(){try{Fixture f;scalar_shapes(f);count_and_window(f);in_shapes(f);source_in_batch(f);native_scalars(f);native_aggregates(f);std::cout<<"NullPropagation source branches and native scalar/aggregate plans passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
