#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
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
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/objects/assert_not_null.hpp"
#include "lemo/catalyst/expressions/window_expressions.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/common/error_data.hpp>
#include <duckdb/execution/expression_executor.hpp>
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
void scalar_shapes(Fixture &f){
    auto rule=f.rule();
    check(value(rule->apply(project(planning_node<c::IsNull>(f.b),f.leaf)))->fast_equals(*c::Literal::false_literal()),"nonnullable IsNull becomes false");
    check(value(rule->apply(project(planning_node<c::IsNotNull>(f.b),f.leaf)))->fast_equals(*c::Literal::true_literal()),"nonnullable IsNotNull becomes true");
    for(bool left:{false,true}){auto comparison=f.compiler.bind_equality(planning_node<c::EqualNullSafe>(left?null():Expr(f.a),left?Expr(f.a):null()));
        check(value(rule->apply(project(comparison,f.leaf)))->fast_equals(*planning_node<c::IsNull>(f.a)),"NULL-safe equality uses IsNull on either non-NULL-literal side");}
    auto assertion=planning_node<c::AssertNotNull>(f.b);check(value(rule->apply(project(assertion,f.leaf)))==f.b,"nonnullable child removes AssertNotNull");
    auto fallible=planning_node<c::AssertNotNull>(f.a);auto check_null=project(planning_node<c::IsNull>(fallible),f.leaf);
    check(rule->apply(check_null)==check_null,"native assertion error cannot disappear through nullable=false");
    auto coalesce=planning_node<c::Coalesce>(c::Expression::Children{null(),f.a,null(),f.b,number(9)});
    auto pruned=planning_cast<const c::Coalesce>(value(rule->apply(project(coalesce,f.leaf))));check(pruned&&pruned->children().to_vector()==c::Expression::Children{f.a,f.b},"Coalesce removes only literal NULLs then truncates after first nonnullable child");
    auto first=planning_node<c::Coalesce>(c::Expression::Children{f.b,f.a});auto once=value(rule->apply(project(first,f.leaf)));
    check(dynamic_cast<const c::Coalesce *>((&*once))&&once->children().to_vector()==c::Expression::Children{f.b},"source first pass retains a one-child Coalesce after truncation");
    check(value(rule->apply(project(once,f.leaf)))==f.b,"next pass removes single-child Coalesce");
    check(value(rule->apply(project(planning_node<c::Coalesce>(c::Expression::Children{null(),null()}),f.leaf)))->fast_equals(*null()),"all literal NULL Coalesce preserves type");
    auto nested_type=d::LogicalType::STRUCT({{"x",d::LogicalType::INTEGER}});auto annotations=c::TypeAnnotations::struct_type(nested_type,{{"x",d::LogicalType::INTEGER,false,{}, {}}});
    auto typed=planning_node<c::Literal>(d::Value(nested_type),annotations);auto nested=value(rule->apply(project(planning_node<c::Coalesce>(c::Expression::Children{typed}),f.leaf)));
    check(nested->data_type()==nested_type&&c::same_type_annotations(nested->type_annotations(),annotations),"nested NULL keeps planning attachments");
    auto cast=f.compiler.bind_cast(planning_node<c::Cast>(null(),d::LogicalType::BIGINT));check(dynamic_cast<const c::Literal *>((&*value(rule->apply(project(cast,f.leaf))))),"native null-intolerant Cast returns typed NULL");
    auto raw=planning_node<c::EqualTo>(null(),f.a);check(value(rule->apply(project(raw,f.leaf)))==raw,"unbound comparison cannot invent null-intolerance");
}
void count_and_window(Fixture &f){
    auto rule=f.rule();auto nullable=lemo::bind_native_count(f.connection,f.a),nonnull=lemo::bind_native_count(f.connection,f.b),all_null=lemo::bind_native_count(f.connection,null()),star=lemo::bind_native_count_star(f.connection);
    for(auto mode:{c::AggregateMode::Partial,c::AggregateMode::PartialMerge,c::AggregateMode::Final,c::AggregateMode::Complete}){
        auto id=c::ExprId::new_expr_id();auto original=planning_node<c::AggregateExpression>(nonnull,mode,false,c::Literal::false_literal(),id);
        auto updated=planning_cast<const c::AggregateExpression>(value(rule->apply(project(original,f.leaf))));
        check(updated&&updated->mode()==mode&&updated->result_id()==id&&!updated->is_distinct()&&updated->filter()==original->filter(),"Count(1) preserves AggregateExpression mode/filter/result identity");
        auto count=planning_cast<const c::NativeAggregateFunction>(updated->aggregate_function());check(count&&lemo::native_count_role(*count)==lemo::NativeCountRole::Arguments&&count->children()[0]->fast_equals(*number(1)),"Count(1) uses verified newly bound native computation");
    }
    auto unchanged=nullable->to_aggregate_expression();check(value(rule->apply(project(unchanged,f.leaf)))==unchanged,"nullable Count is not Count(1)");
    auto distinct=nonnull->to_aggregate_expression(true);check(value(rule->apply(project(distinct,f.leaf)))==distinct,"distinct Count does not become Count(1)");
    auto zero=value(rule->apply(project(all_null->to_aggregate_expression(true),f.leaf)));auto conversion=planning_cast<const c::Cast>(zero);
    check(conversion&&conversion->binding_matches_input()&&f.compiler.evaluate_constant(zero).GetValue<int64_t>()==0,"all-NULL Count including DISTINCT folds to real native cast zero");
    auto star_expr=star->to_aggregate_expression();check(value(rule->apply(project(star_expr,f.leaf)))==star_expr,"native CountStar is never source Count(empty)");
    auto frame=planning_node<c::SpecifiedWindowFrame>(c::RowFrame,planning_node<c::UnboundedPreceding>(),planning_node<c::UnboundedFollowing>());
    auto spec=planning_node<c::WindowSpecDefinition>(c::Expression::Children{},c::SortOrder::Ordering{},frame);
    auto window=planning_node<c::WindowExpression>(all_null->to_aggregate_expression(),spec);auto window_zero=value(rule->apply(project(window,f.leaf)));
    check(dynamic_cast<const c::Cast *>((&*window_zero))&&f.compiler.evaluate_constant(window_zero).GetValue<int64_t>()==0,"one upward pass removes Count(NULL) Window after Count becomes Cast(0L)");
    auto failing_filter=planning_node<c::AssertNotNull>(literal(d::Value(d::LogicalType::BOOLEAN)));
    auto filtered=all_null->to_aggregate_expression(false,failing_filter);
    check(value(rule->apply(project(filtered,f.leaf)))==filtered,"Count(NULL) cannot discard a throwable FILTER");
    auto failing_spec=planning_node<c::WindowSpecDefinition>(c::Expression::Children{planning_node<c::AssertNotNull>(f.a)},c::SortOrder::Ordering{},frame);
    auto failing_window=planning_node<c::WindowExpression>(f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value::BIGINT(0)),d::LogicalType::BIGINT)),failing_spec);
    check(value(rule->apply(project(failing_window,f.leaf)))==failing_window,"zero Window cannot discard throwable partition specification");
    auto int_zero=f.compiler.bind_cast(planning_node<c::Cast>(number(0),d::LogicalType::BIGINT));auto guarded=project(planning_node<c::WindowExpression>(int_zero,spec),f.leaf);check(rule->apply(guarded)==guarded,"window pattern does not widen 0L to arbitrary numeric zero");
    rejects([&]{planning_node<c::NullPropagation>()->apply(project(all_null->to_aggregate_expression(),f.leaf));},"Count identity adapter");
    rejects([&]{planning_node<c::NullPropagation>(c::CastSupport::CastFactory{},f.counts())->apply(project(all_null->to_aggregate_expression(),f.leaf));},"Cast binding is not configured");
    auto bad=f.counts();auto access=c::CurrentAccess::get();bad.count=decltype(bad.count)::make(access,c::qualify_native(f.owner),[](e::PlanningOwnerAccess &,const NativeCapture &capture,Expr child)->e::PlanningBorrow<const c::AggregateFunction>{return lemo::bind_native_max(*capture.get().get(),child);});rejects([&]{planning_node<c::NullPropagation>(f.casts(),bad)->apply(project(nonnull->to_aggregate_expression(),f.leaf));},"incompatible descriptor");
    auto assert_arg=planning_node<c::AssertNotNull>(f.a);auto fallible=lemo::bind_native_count(f.connection,assert_arg)->to_aggregate_expression();check(value(rule->apply(project(fallible,f.leaf)))==fallible,"Count(1) cannot erase a possibly failing assertion argument");
}
void count_elimination_qualification(Fixture &f) {
    const auto random = planning_node<c::ApplyFunctionExpression>(
        lemo::bind_native_scalar_function(f.connection, "main", "random", {}), c::Expression::Children{});
    const Expr volatile_nonnull = planning_node<c::IsNull>(random);
    check(!volatile_nonnull->nullable() && !volatile_nonnull->deterministic() && !volatile_nonnull->throwable(),
        "real native nonnullable volatile input isolates Count determinism qualification");
    const auto count_volatile = lemo::bind_native_count(f.connection, volatile_nonnull);
    const auto count_safe = lemo::bind_native_count(f.connection, f.b);
    const auto count_null = lemo::bind_native_count(f.connection, null());
    for (auto mode : {c::AggregateMode::Partial, c::AggregateMode::PartialMerge, c::AggregateMode::Final, c::AggregateMode::Complete}) {
        for (bool distinct : {false, true}) {
            const auto id = c::ExprId::new_expr_id();
            const auto original = planning_node<c::AggregateExpression>(count_volatile, mode, distinct, c::Literal::true_literal(), id);
            const auto input = project(original, f.leaf);
            check(f.rule()->apply(input) == input && f.rule()->apply(input) == input,
                "Count cannot discard a volatile argument in any source mode or DISTINCT shape");
            const auto filtered = planning_node<c::AggregateExpression>(count_null, mode, distinct, volatile_nonnull, id);
            const auto filter_plan = project(filtered, f.leaf);
            check(f.rule()->apply(filter_plan) == filter_plan && f.rule()->apply(filter_plan) == filter_plan,
                "Count(NULL) cannot discard a volatile FILTER in any source mode or DISTINCT shape");
        }
        // FILTER survives Count(1), so its determinism must not disqualify this rewrite.
        const auto id = c::ExprId::new_expr_id();
        const auto original = planning_node<c::AggregateExpression>(count_safe, mode, false, volatile_nonnull, id);
        const auto updated = planning_cast<const c::AggregateExpression>(value(f.rule()->apply(project(original, f.leaf))));
        check(bool(updated), "qualified Count remains an AggregateExpression");
        const auto function = planning_cast<const c::NativeAggregateFunction>(updated->aggregate_function());
        check(function && function->children()[0]->fast_equals(*number(1)) && updated->filter() == original->filter() &&
            updated->mode() == mode && updated->result_id() == id && !updated->is_distinct(),
            "Count(1) preserves the actual FILTER, mode and result identity without unnecessary FILTER qualification");
    }
    const auto safe_filter = f.compiler.bind_comparison(planning_node<c::GreaterThan>(f.a, number(0)));
    for (bool distinct : {false, true}) {
        const auto original = count_null->to_aggregate_expression(distinct, safe_filter);
        const auto result = value(f.rule()->apply(project(original, f.leaf)));
        check(planning_cast<const c::Cast>(result) && f.compiler.evaluate_constant(result).GetValue<int64_t>() == 0,
            "Count(NULL) with deterministic nonthrowing row FILTER retains typed-zero optimization");
    }
    const auto bad = f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")), d::LogicalType::INTEGER));
    const auto bad_filter = f.compiler.bind_comparison(planning_node<c::GreaterThan>(bad, number(0)));
    const auto fallible = project(count_null->to_aggregate_expression(false, bad_filter), f.leaf);
    check(bad_filter->deterministic() && bad_filter->throwable() && f.rule()->apply(fallible) == fallible,
        "Count(NULL) retains existing protection for a deterministic throwable native FILTER");
}
class InExecutor final:public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs{std::tuple<NativeCapture,bool> fields;};friend struct c::NodeFactory<InExecutor>;
    static GCArgs prepare(e::PlanningOwnerAccess &,Fixture &fixture,bool legacy){return {{c::qualify_native(fixture.owner),legacy}};}
public:
    InExecutor(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "SourceOptimizeInBatch";}
    std::vector<Batch> batches()const override{auto access=c::CurrentAccess::get();const auto &capture=fields_.get<0>();c::NullPropagation::Options options;options.legacy_null_in_empty_behavior=fields_.get<1>();
        c::OptimizeIn::Bindings in;
        in.equality=decltype(in.equality)::make(access,capture,[](e::PlanningOwnerAccess &,const NativeCapture &value,const Expr &l,const Expr &r)->e::PlanningBorrow<const c::EqualTo>{return planning_cast<const c::EqualTo>(compiler_for(value).bind_equality(planning_node<c::EqualTo>(l,r)));});
        in.in=decltype(in.in)::make(access,capture,[](e::PlanningOwnerAccess &,const NativeCapture &value,const e::PlanningBorrow<const c::In> &node)->e::PlanningBorrow<const c::In>{return compiler_for(value).bind_in(node);});
        in.in_set=decltype(in.in_set)::make(access,capture,[](e::PlanningOwnerAccess &,const NativeCapture &value,const e::PlanningBorrow<const c::InSet> &node)->e::PlanningBorrow<const c::InSet>{return compiler_for(value).bind_in_set(node);});
        return {{"EliminateSubqueryAliases",once,{planning_node<c::EliminateSubqueryAliases>()}},{"ConstantFolding",fixed_point(10),{planning_node<c::NullPropagation>(native_casts(capture.get()),native_counts(capture.get()),options),planning_node<c::ConstantFolding>(native_evaluator(capture.get())),planning_node<c::BooleanSimplification>(),planning_node<c::OptimizeIn>(10,in)}}};
    }
private:c::PlanningFields<NativeCapture,bool> fields_;
};
void source_in_batch(Fixture &f){
    for(bool legacy:{false,true})for(bool empty:{false,true}){
        auto in=f.compiler.bind_in(planning_node<c::In>(null(),empty?c::Expression::Children{}:c::Expression::Children{number(1)},legacy));
        auto result=value(planning_node<InExecutor>(f,legacy)->execute(project(in,f.leaf)));
        check(result->fast_equals(*(empty&&!legacy?Expr(c::Literal::false_literal()):Expr(planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN))))),"source four-rule IN batch converges for NULL/empty/legacy matrix");
    }
    auto in=f.compiler.bind_in(planning_node<c::In>(f.a,c::Expression::Children{number(1),number(1)},false));
    auto result=value(planning_node<InExecutor>(f,false)->execute(project(in,f.leaf)));
    check(dynamic_cast<const c::EqualTo *>((&*result))&&result->resolved(),"source IN batch deduplicates and rebinds singleton equality");
}
void in_shapes(Fixture &f){
    for(bool ansi:{false,true})for(const auto explicit_legacy:std::vector<std::optional<bool>>{{},false,true}){
        c::NullPropagation::Options options;options.ansi_enabled=ansi;options.legacy_null_in_empty_behavior=explicit_legacy;auto rule=f.rule(options);bool legacy=explicit_legacy.value_or(!ansi);
        for(bool empty:{false,true}){auto in=f.compiler.bind_in(planning_node<c::In>(null(),empty?c::Expression::Children{}:c::Expression::Children{number(1)},legacy));auto result=value(rule->apply(project(in,f.leaf)));
            check(result->fast_equals(*(empty&&!legacy?Expr(c::Literal::false_literal()):Expr(planning_node<c::Literal>(d::Value(d::LogicalType::BOOLEAN))))),"query ANSI/default/explicit legacy NULL-IN matrix");}
    }
    auto in=f.compiler.bind_in(planning_node<c::In>(f.a,c::Expression::Children{},false));auto no_signal=project(in,f.leaf);check(f.rule()->apply(no_signal)==no_signal,"source exact pruning does not independently add IN pattern");
    auto mismatch=f.compiler.bind_in(planning_node<c::In>(null(),c::Expression::Children{},true));rejects([&]{f.rule()->apply(project(mismatch,f.leaf));},"configuration differ");
    auto inner=planning_node<c::LocalRelation>(Attrs{attr("v")});auto hint=std::make_shared<c::HintInfo>(c::HintInfo{c::BROADCAST});
    auto q=planning_node<c::ListQuery>(inner,c::Expression::Children{},c::ExprId::new_expr_id(),1,c::Expression::Children{},hint);
    auto predicate=f.compiler.bind_in_subquery(planning_node<c::InSubquery>(c::Expression::Children{null()},q));
    auto result=planning_cast<const c::If>(value(f.rule()->apply(project(predicate,f.leaf))));auto exists=planning_cast<const c::Exists>(result->predicate());
    check(exists&&exists->plan()==inner&&exists->outer_attrs().empty()&&exists->join_cond().empty()&&!exists->hint(),"qualified uncorrelated IN subquery constructs fresh Exists(plan) without a join hint");
    check(dynamic_cast<const c::Literal *>((&*result->true_value()))&&result->true_value()->nullable()&&result->false_value()->fast_equals(*c::Literal::false_literal()),"NULL IN subquery distinguishes empty result via conditional NULL/false");
    auto correlated=planning_node<c::ListQuery>(inner,c::Expression::Children{},c::ExprId::new_expr_id(),1,c::Expression::Children{c::Literal::true_literal()});
    auto protected_in=f.compiler.bind_in_subquery(planning_node<c::InSubquery>(c::Expression::Children{null()},correlated));auto protected_plan=project(protected_in,f.leaf);check(f.rule()->apply(protected_plan)==protected_plan,"new behavior keeps IN subquery with join conditions");
    // Rule ineffectiveness is query-scoped, so a different SQLConf snapshot needs a fresh tree.
    auto legacy_query=planning_node<c::ListQuery>(inner,c::Expression::Children{},c::ExprId::new_expr_id(),1,c::Expression::Children{c::Literal::true_literal()});
    auto legacy_in=f.compiler.bind_in_subquery(planning_node<c::InSubquery>(c::Expression::Children{null()},legacy_query));
    c::NullPropagation::Options legacy;legacy.legacy_null_in_empty_behavior=true;
    auto legacy_plan=project(legacy_in,f.leaf);
    check(f.rule(legacy)->apply(legacy_plan)==legacy_plan,"legacy NULL IN subquery retains join conditions");
}
// Structural rule qualification only: these cases do not execute a Window or subquery backend.
void window_and_subquery_qualification(Fixture &f) {
    const auto random = planning_node<c::ApplyFunctionExpression>(
        lemo::bind_native_scalar_function(f.connection, "main", "random", {}), c::Expression::Children{});
    const auto frame = planning_node<c::SpecifiedWindowFrame>(c::RowFrame,
        planning_node<c::UnboundedPreceding>(), planning_node<c::UnboundedFollowing>());
    const auto count_null = lemo::bind_native_count(f.connection, null())->to_aggregate_expression();
    for (bool throwing : {false, true}) for (bool ordering : {false, true}) {
        const Expr key = throwing ? Expr(planning_node<c::AssertNotNull>(f.a)) : Expr(random);
        const auto spec = planning_node<c::WindowSpecDefinition>(
            ordering ? c::Expression::Children{} : c::Expression::Children{key},
            ordering ? c::SortOrder::Ordering{planning_node<c::SortOrder>(key, c::SortDirection::ascending())} : c::SortOrder::Ordering{}, frame);
        check(throwing ? spec->throwable() : (!spec->deterministic() && !spec->throwable()),
            "Window partition/order independently expose throwable or real native volatile computation");
        const auto window = planning_node<c::WindowExpression>(count_null, spec);
        const auto input = project(window, f.leaf);
        const auto retained = f.rule()->apply(input);
        check(retained == input && f.rule()->apply(retained) == retained,
            "ineligible Window retains its original Count(NULL) before child rewriting and stays stable");
        const auto retained_window = planning_cast<const c::WindowExpression>(value(retained));
        check(retained_window && retained_window->window_function() == count_null && retained_window->window_spec() == spec,
            "Window guard preserves aggregate identity and specification rather than leaving a scalar function");
        const auto combined = planning_node<c::Project>(c::Project::ProjectList{
            planning_node<c::Alias>(window, "window_result"), planning_node<c::Alias>(count_null, "ordinary_count")}, f.leaf);
        const auto rewritten = planning_cast<const c::Project>(f.rule()->apply(combined));
        const auto ordinary = planning_cast<const c::Alias>(rewritten->project_list()[1])->child();
        check(planning_cast<const c::Alias>(rewritten->project_list()[0])->child() == window &&
            planning_cast<const c::Cast>(ordinary) && f.compiler.evaluate_constant(ordinary).GetValue<int64_t>() == 0,
            "skipping a Window does not mark its shared Count ineffective outside that Window");
        const auto fresh_window = planning_node<c::WindowExpression>(count_null, spec);
        const auto fixed = planning_node<InExecutor>(f, false)->execute(project(fresh_window, f.leaf));
        const auto fixed_window = planning_cast<const c::WindowExpression>(value(fixed));
        check(fixed_window && fixed_window->window_function() == count_null && fixed_window->window_spec() == spec,
            "original four-rule fixed point does not leave Window(Cast(0L), spec)");
        const auto scalar_window = planning_node<c::WindowExpression>(
            f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value::BIGINT(0)), d::LogicalType::BIGINT)), spec);
        const auto scalar_plan = project(scalar_window, f.leaf);
        check(f.rule()->apply(scalar_plan) == scalar_plan, "existing scalar-zero Window also retains ineligible specification");
    }
    const auto safe_spec = planning_node<c::WindowSpecDefinition>(
        c::Expression::Children{f.a},
        c::SortOrder::Ordering{planning_node<c::SortOrder>(f.b, c::SortDirection::ascending())}, frame);
    check(safe_spec->deterministic() && !safe_spec->throwable(), "safe Window fixture qualifies independently");
    const auto safe_window = planning_node<c::WindowExpression>(count_null, safe_spec);
    const auto safe_result = value(f.rule()->apply(project(safe_window, f.leaf)));
    check(planning_cast<const c::Cast>(safe_result) && f.compiler.evaluate_constant(safe_result).GetValue<int64_t>() == 0,
        "safe nonempty partition and order still permit Count(NULL) Window elimination");
    const auto bad_filter = f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")), d::LogicalType::BOOLEAN));
    const auto volatile_filter = f.compiler.bind_comparison(planning_node<c::GreaterThan>(random, literal(d::Value::DOUBLE(0.5))));
    for (const Expr &filter : {Expr(bad_filter), Expr(volatile_filter)}) {
        const auto filtered_count = lemo::bind_native_count(f.connection, null())->to_aggregate_expression(false, filter);
        const auto filtered_window = planning_node<c::WindowExpression>(filtered_count, safe_spec);
        const auto input = project(filtered_window, f.leaf);
        const auto retained = f.rule()->apply(input);
        const auto result = planning_cast<const c::WindowExpression>(value(retained));
        check(result && result->window_function() == filtered_count && result->window_spec() == safe_spec &&
            f.rule()->apply(retained) == retained,
            "safe Window specification does not bypass Count(NULL) FILTER qualification");
    }
    const auto inner = planning_node<c::LocalRelation>(Attrs{attr("v")});
    const auto volatile_plan = project(random, inner);
    for (bool legacy : {false, true}) {
        c::NullPropagation::Options options; options.legacy_null_in_empty_behavior = legacy;
        for (int shape = 0; shape < 4; ++shape) {
            const Plan plan = shape == 3 ? Plan(volatile_plan) : Plan(inner);
            const auto id = c::ExprId::new_expr_id();
            const auto query = planning_node<c::ListQuery>(plan,
                shape == 1 ? c::Expression::Children{f.a} : c::Expression::Children{}, id, 1,
                shape == 2 ? c::Expression::Children{c::Literal::true_literal()} : c::Expression::Children{});
            check(query->is_correlated() == (shape == 1) && query->join_cond().empty() == (shape != 2) &&
                query->deterministic() == (shape != 3), "subquery fixtures isolate outer metadata, join conditions and plan volatility");
            const Expr probe = shape == 3 ? literal(d::Value(d::LogicalType::DOUBLE)) : null();
            const auto membership = f.compiler.bind_in_subquery(planning_node<c::InSubquery>(c::Expression::Children{probe}, query));
            const auto input = project(membership, f.leaf);
            const auto rewritten = f.rule(options)->apply(input);
            if (shape != 0) {
                check(rewritten == input && f.rule(options)->apply(rewritten) == rewritten,
                    "both legacy modes retain correlated, conditioned and volatile NULL-probe subqueries");
                const auto fresh_membership = f.compiler.bind_in_subquery(
                    planning_node<c::InSubquery>(c::Expression::Children{probe}, query));
                const auto negated = project(planning_node<c::Not>(fresh_membership), f.leaf);
                check(f.rule(options)->apply(negated) == negated, "fresh NOT wrapper cannot bypass subquery qualification");
            } else if (legacy) {
                const auto result = value(rewritten);
                check(planning_cast<const c::Literal>(result) && result->data_type() == d::LogicalType::BOOLEAN &&
                    f.compiler.evaluate_constant(result).IsNull(), "qualified legacy NULL IN subquery still folds to BOOLEAN NULL");
            } else {
                const auto result = planning_cast<const c::If>(value(rewritten));
                check(bool(result), "qualified nonlegacy subquery retains existence-based result");
                const auto exists = planning_cast<const c::Exists>(result->predicate());
                check(exists && exists->plan() == plan && exists->expr_id() != id && exists->outer_attrs().empty() &&
                    exists->join_cond().empty() && result->true_value()->fast_equals(*literal(d::Value(d::LogicalType::BOOLEAN))) &&
                    result->false_value()->fast_equals(*c::Literal::false_literal()),
                    "qualified nonlegacy result uses fresh Exists and exact NULL/false branches");
            }
        }
    }
}
// Plan references have no ordinary expression-child path to their held LP.
// These are structural qualification cases, not subquery execution evidence.
void subquery_expression_error_qualification(Fixture &f) {
    const auto inner = planning_node<c::LocalRelation>(Attrs{attr("v")});
    const auto bad_value = f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")), d::LogicalType::INTEGER));
    const auto bad_condition = f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")), d::LogicalType::BOOLEAN));
    const Plan bad_project = project(bad_value, inner);
    const Plan bad_filter = planning_node<c::Filter>(bad_condition, inner);
    const Expr scalar = planning_node<c::ScalarSubquery>(bad_project);
    const Plan nested_once = project(scalar, inner);
    const Expr nested_scalar = planning_node<c::ScalarSubquery>(nested_once);
    const Plan nested_twice = project(nested_scalar, inner);
    const Expr exists = planning_node<c::Exists>(bad_project);
    const Plan nested_exists = planning_node<c::Filter>(exists, inner);
    check(bad_value->deterministic() && bad_value->throwable() && bad_condition->throwable() &&
        !scalar->throwable() && !nested_scalar->throwable() && !exists->throwable(),
        "fixtures distinguish held-plan errors from ordinary expression throwable facts");
    const Plan safe_project = project(number(7), inner);
    const Plan safe_nested = project(planning_node<c::ScalarSubquery>(
        project(planning_node<c::ScalarSubquery>(safe_project), inner)), inner);
    for (bool legacy : {false, true}) {
        c::NullPropagation::Options options; options.legacy_null_in_empty_behavior = legacy;
        auto rule = f.rule(options);
        for (const Plan &plan : {bad_project, bad_filter, nested_once, nested_twice, nested_exists}) {
            const auto query = planning_node<c::ListQuery>(plan, c::Expression::Children{}, c::ExprId::new_expr_id(), 1);
            check(!query->is_correlated() && query->join_cond().empty() && query->deterministic(),
                "error-only subquery reaches the recursive throwable gate independently");
            for (bool negate : {false, true}) {
                const Expr membership = f.compiler.bind_in_subquery(
                    planning_node<c::InSubquery>(c::Expression::Children{null()}, query));
                const auto input = project(negate ? Expr(planning_node<c::Not>(membership)) : membership, f.leaf);
                const auto retained = rule->apply(input);
                check(retained == input && rule->apply(retained) == retained,
                    "both legacy modes retain direct and nested subquery errors under fresh IN/NOT wrappers");
            }
        }
        for (const Plan &plan : {safe_project, safe_nested}) {
            const auto query = planning_node<c::ListQuery>(plan, c::Expression::Children{}, c::ExprId::new_expr_id(), 1);
            const Expr membership = f.compiler.bind_in_subquery(
                planning_node<c::InSubquery>(c::Expression::Children{null()}, query));
            const auto input = project(membership, f.leaf);
            const auto optimized = rule->apply(input);
            const auto result = value(optimized);
            if (legacy) {
                check(optimized == input && rule->apply(optimized) == optimized,
                    "legacy NULL folding retains non-leaf subqueries even if their expressions are safe");
            } else {
                const auto conditional = planning_cast<const c::If>(result);
                const auto predicate = conditional ? planning_cast<const c::Exists>(conditional->predicate()) : nullptr;
                check(predicate && predicate->plan() == plan && predicate->expr_id() != query->expr_id() &&
                    conditional->true_value()->fast_equals(*literal(d::Value(d::LogicalType::BOOLEAN))) &&
                    conditional->false_value()->fast_equals(*c::Literal::false_literal()),
                    "safe nested nonlegacy subquery retains fresh existence test and NULL/false branches");
            }
        }
    }
}
// In lowering keeps fallible candidates lazy for a NULL probe. The rule's
// independent eligibility gate still retains the original membership shape.
void null_probe_qualification(Fixture &f) {
    const auto conversion_error = [&](auto action) {
        bool observed = false;
        try { action(); }
        catch (const d::Exception &error) {
            check(d::ErrorData(error).Type() == d::ExceptionType::CONVERSION &&
                std::string(error.what()).find("bad") != std::string::npos,
                "NULL probe must retain the actual native bad-string conversion");
            observed = true;
        }
        check(observed, "a non-NULL probe must evaluate the reachable candidate");
    };
    const auto bad = f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")), d::LogicalType::INTEGER));
    for (bool legacy : {false, true}) {
        c::NullPropagation::Options options; options.legacy_null_in_empty_behavior = legacy;
        const auto membership = f.compiler.bind_in(planning_node<c::In>(null(), c::Expression::Children{bad}, legacy));
        const auto reachable = f.compiler.bind_in(planning_node<c::In>(number(1), c::Expression::Children{bad}, legacy));
        conversion_error([&] { (void)f.compiler.evaluate_constant(reachable); });
        check(membership->deterministic() && membership->throwable(), "determinism alone does not qualify native IN elimination");
        for (bool negated : {false, true}) {
            const Expr expression = negated ? Expr(planning_node<c::Not>(membership)) : Expr(membership);
            const auto input = project(expression, f.leaf);
            const auto unchanged = f.rule(options)->apply(input);
            check(unchanged == input && f.rule(options)->apply(unchanged) == unchanged,
                "unsafe NULL-probe IN/NOT IN is retained without eager evaluation and remains stable");
            check(f.compiler.evaluate_constant(expression).IsNull(), "original native NULL probe skips its candidate");
            check(f.compiler.evaluate_constant(value(unchanged)).IsNull(), "NullPropagation preserves native NULL-probe behavior");
            const auto optimized = planning_node<InExecutor>(f, legacy)->execute(input);
            check(f.compiler.evaluate_constant(value(optimized)).IsNull(), "fixed-point batch preserves lazy NULL-probe behavior");
        }
        const auto safe = f.compiler.bind_in(planning_node<c::In>(null(), c::Expression::Children{number(1), null()}, legacy));
        const auto folded = value(f.rule(options)->apply(project(safe, f.leaf)));
        check(planning_cast<const c::Literal>(folded) && folded->data_type() == d::LogicalType::BOOLEAN &&
            f.compiler.evaluate_constant(folded).IsNull(), "qualified nonempty list retains source typed-NULL optimization");
    }
    const auto random = planning_node<c::ApplyFunctionExpression>(
        lemo::bind_native_scalar_function(f.connection, "main", "random", {}), c::Expression::Children{});
    const auto volatile_in = f.compiler.bind_in(planning_node<c::In>(literal(d::Value(d::LogicalType::DOUBLE)),
        c::Expression::Children{random}));
    check(volatile_in->binding_matches_input() && !volatile_in->deterministic(), "real native volatility reaches IN qualification");
    const auto volatile_plan = project(volatile_in, f.leaf);
    check(f.rule()->apply(volatile_plan) == volatile_plan, "NULL probe does not discard native volatile computation");
    const auto unknown = project(planning_node<c::In>(null(), c::Expression::Children{number(1)}), f.leaf);
    check(f.rule()->apply(unknown) == unknown, "missing native qualification never proves eliminability");
    const auto dangerous = f.compiler.bind_in(planning_node<c::In>(null(), c::Expression::Children{bad}));
    const auto unreachable = planning_node<c::If>(c::Literal::false_literal(), dangerous,
        literal(d::Value(d::LogicalType::BOOLEAN)));
    const auto optimized = value(planning_node<InExecutor>(f, false)->execute(project(unreachable, f.leaf)));
    check(optimized->data_type() == d::LogicalType::BOOLEAN && f.compiler.evaluate_constant(optimized).IsNull(),
        "unreachable IN error remains unreachable through the original fixed-point batch");
}
void scalar_elimination_qualification(Fixture &f) {
    const auto conversion_error = [&](auto action) {
        bool observed = false;
        try { action(); }
        catch (const d::Exception &error) {
            check(d::ErrorData(error).Type() == d::ExceptionType::CONVERSION &&
                std::string(error.what()).find("bad") != std::string::npos,
                "scalar elimination retains native CONVERSION rather than an arbitrary error");
            observed = true;
        }
        check(observed, "scalar elimination must not erase a reachable conversion error");
    };
    // Volatile expressions use ordinary vector execution, not the constant-only evaluator.
    const auto execute = [&](const Expr &expression) {
        auto native = f.compiler.compile(expression);
        d::DataChunk input;
        input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER});
        input.SetChildCardinality(1); input.SetValue(0, 0, d::Value::INTEGER(1));
        d::Vector output(expression->data_type());
        f.connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*f.connection.context, *native);
            executor.ExecuteExpression(input, output);
        });
        return output.GetValue(0);
    };
    const auto bad = f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")), d::LogicalType::INTEGER));
    Expr reachable;
    for (bool null_first : {false, true}) {
        const auto comparison = f.compiler.bind_equality(planning_node<c::EqualTo>(
            null_first ? null() : Expr(bad), null_first ? Expr(bad) : null()));
        check(comparison->null_intolerant() && comparison->deterministic() && comparison->throwable(),
            "real native comparison exposes result null intolerance and child error independently");
        const auto input = project(comparison, f.leaf);
        const auto retained = f.rule()->apply(input);
        check(retained == input && f.rule()->apply(retained) == retained,
            "fallible null-intolerant expression is retained without eager evaluation and is stable");
        if (null_first) {
            check(f.compiler.evaluate_constant(comparison).IsNull() &&
                f.compiler.evaluate_constant(value(retained)).IsNull(),
                "native NULL-first short circuit remains legal without this optional optimization");
        } else {
            reachable = comparison;
            conversion_error([&] { (void)f.compiler.evaluate_constant(comparison); });
            conversion_error([&] { (void)f.compiler.evaluate_constant(value(retained)); });
            conversion_error([&] { (void)planning_node<InExecutor>(f, false)->execute(input); });
        }
    }
    const auto text = attr("text", true, d::LogicalType::VARCHAR);
    lemo::CatalystExpressionCompiler row_compiler(f.connection, c::AttributeSeq(Attrs{text}));
    const auto row_cast = row_compiler.bind_cast(planning_node<c::Cast>(text, d::LogicalType::INTEGER));
    const auto row_comparison = row_compiler.bind_equality(planning_node<c::EqualTo>(row_cast, null()));
    const auto row_plan = project(row_comparison, planning_node<c::LocalRelation>(Attrs{text}));
    check(!row_comparison->foldable() && f.rule()->apply(row_plan) == row_plan,
        "nonfoldable row errors survive NULL propagation");
    conversion_error([&] {
        auto native = row_compiler.compile(row_comparison);
        d::DataChunk input;
        input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::VARCHAR});
        input.SetChildCardinality(1); input.SetValue(0, 0, d::Value("bad"));
        f.connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor executor(*f.connection.context, *native);
            d::Vector output(d::LogicalType::BOOLEAN); executor.ExecuteExpression(input, output);
        });
    });
    const auto random = planning_node<c::ApplyFunctionExpression>(
        lemo::bind_native_scalar_function(f.connection, "main", "random", {}), c::Expression::Children{});
    const auto volatile_comparison = f.compiler.bind_equality(planning_node<c::EqualTo>(random, literal(d::Value(d::LogicalType::DOUBLE))));
    check(volatile_comparison->null_intolerant() && !volatile_comparison->deterministic() && !volatile_comparison->throwable(),
        "real native volatility is distinct from scalar errors");
    const auto volatile_plan = project(volatile_comparison, f.leaf);
    check(f.rule()->apply(volatile_plan) == volatile_plan && execute(volatile_comparison).IsNull(),
        "nonthrowing volatile NULL comparison retains its native computation");
    for (bool negate : {false, true}) {
        const Expr child = planning_node<c::IsNull>(random);
        const Expr expression = negate ? Expr(planning_node<c::IsNotNull>(child)) : Expr(planning_node<c::IsNull>(child));
        check(!child->nullable() && !child->deterministic() && !child->throwable(),
            "nonnullable native computation can still be volatile");
        const auto input = project(expression, f.leaf);
        check(f.rule()->apply(input) == input && f.rule()->apply(input) == input,
            "IS NULL and IS NOT NULL retain volatile nonnullable children");
        check(execute(expression).GetValue<bool>() == negate,
            "retained native nested NULL checks preserve Boolean result");
        const Expr fallible_child = planning_node<c::IsNull>(bad);
        const Expr fallible = negate ? Expr(planning_node<c::IsNotNull>(fallible_child)) : Expr(planning_node<c::IsNull>(fallible_child));
        const auto fallible_plan = project(fallible, f.leaf);
        check(f.rule()->apply(fallible_plan) == fallible_plan, "NULL check keeps existing exception protection");
        conversion_error([&] { (void)f.compiler.evaluate_constant(fallible); });
    }
    const auto safe = f.compiler.bind_equality(planning_node<c::EqualTo>(number(1), null()));
    const auto folded = value(f.rule()->apply(project(safe, f.leaf)));
    check(planning_cast<const c::Literal>(folded) && folded->data_type() == d::LogicalType::BOOLEAN &&
        f.compiler.evaluate_constant(folded).IsNull(), "qualified scalar comparison still folds to typed NULL");
    const auto unreachable = planning_node<c::If>(c::Literal::false_literal(), reachable,
        literal(d::Value(d::LogicalType::BOOLEAN)));
    const auto optimized = value(planning_node<InExecutor>(f, false)->execute(project(unreachable, f.leaf)));
    check(optimized->data_type() == d::LogicalType::BOOLEAN && f.compiler.evaluate_constant(optimized).IsNull(),
        "unreachable scalar conversion stays unreachable through the original fixed point");
}
void null_safe_operand_errors(Fixture &f) {
    const auto bad = f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")), d::LogicalType::INTEGER));
    for (bool null_first : {false, true}) {
        const auto comparison = f.compiler.bind_equality(planning_node<c::EqualNullSafe>(
            null_first ? null() : Expr(bad), null_first ? Expr(bad) : null()));
        check(comparison->throwable(), "native null-safe equality exposes the operand error");
        bool conversion_error = false;
        try { (void)f.compiler.evaluate_constant(comparison); }
        catch (const d::Exception &error) {
            conversion_error = d::ErrorData(error).Type() == d::ExceptionType::CONVERSION &&
                std::string(error.what()).find("bad") != std::string::npos;
        }
        check(conversion_error, "native null-safe equality evaluates the fallible operand");
        const auto input = project(comparison, f.leaf);
        check(f.rule()->apply(input) == input,
            "NullPropagation retains native null-safe equality with a fallible operand");
    }
}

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

auto execute_grouped(d::Connection &con,const e::PlanningBorrow<const c::Aggregate> &plan,const std::string &input_sql) {
    const auto extracted=c::PhysicalAggregation::unapply(plan);
    d::unique_ptr<d::LogicalOperator> input;
    auto statements=con.ExtractStatements(input_sql);
    con.context->RunFunctionInTransaction([&]{ d::Planner planner(*con.context); planner.CreatePlan(std::move(statements.at(0))); input=std::move(planner.plan); });
    const auto bindings=input->GetColumnBindings();
    lemo::CatalystExpressionCompiler compiler(con,c::AttributeSeq(plan->child()->output()));
    const auto columns=[&](d::unique_ptr<d::Expression> expression,const auto &layout) {
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,[&](auto &ref,auto &node){
            node=d::make_uniq<d::BoundColumnRefExpression>(ref.GetReturnType(),layout.at(ref.Index()));
        }); return expression;
    };
    d::vector<d::unique_ptr<d::Expression>> calls;
    c::LogicalPlan::Attributes output_attributes;
    for(const auto &group:extracted->grouping_expressions) output_attributes.push_back(group->to_attribute());
    for(const auto &aggregate:extracted->aggregate_expressions) {
        auto function=planning_cast<const c::NativeAggregateFunction>(aggregate->aggregate_function());
        check(bool(function),"group fixture requires real native aggregate definitions");
        d::unique_ptr<d::Expression> call=lemo::restore_native_aggregate_function(con,*function);
        call->Cast<d::BoundAggregateExpression>().GetAggregateTypeMutable() =
            aggregate->is_distinct() ? d::AggregateType::DISTINCT : d::AggregateType::NON_DISTINCT;
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(call,[&](auto &ref,auto &node){
            node=compiler.compile(function->children()[ref.Index()]);
        });
        if (aggregate->filter()) call->Cast<d::BoundAggregateExpression>().GetFilterMutable()=compiler.compile(*aggregate->filter());
        calls.push_back(columns(std::move(call),bindings)); output_attributes.push_back(aggregate->result_attribute());
    }
    auto grouped=d::make_uniq<d::LogicalAggregate>(d::TableIndex(210),d::TableIndex(211),std::move(calls));
    for(const auto &group:extracted->grouping_expressions) grouped->groups.push_back(columns(compiler.compile(group),bindings));
    grouped->children.push_back(std::move(input)); const auto result_bindings=grouped->GetColumnBindings();
    lemo::CatalystExpressionCompiler results(con,c::AttributeSeq(output_attributes));
    d::vector<d::unique_ptr<d::Expression>> projections;
    for(const auto &output:extracted->result_expressions) projections.push_back(columns(results.compile(output),result_bindings));
    auto root=d::make_uniq<d::LogicalProjection>(d::TableIndex(212),std::move(projections)); root->children.push_back(std::move(grouped));
    root->ResolveOperatorTypes(); auto result=con.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root))); result->Complete();
    if(result->HasError()) result->ThrowError(); return result;
}

void same_rows(d::QueryResult &actual,d::QueryResult &expected){
    actual.Complete();expected.Complete();if(actual.HasError())actual.ThrowError();if(expected.HasError())expected.ThrowError();
    check(actual.RowCount()==expected.RowCount()&&actual.ColumnCount()==expected.ColumnCount(),"native aggregate cardinality matches independent SQL");
    check(actual.GetTypes()==expected.GetTypes(),"native aggregate output types match independent SQL");
    std::vector<bool> matched(expected.RowCount(),false);
    for(size_t row=0;row<actual.RowCount();++row){
        bool found=false;
        for(size_t candidate=0;candidate<expected.RowCount();++candidate){
            if(matched[candidate])continue;
            bool equal=true;
            for(size_t col=0;col<actual.ColumnCount();++col)
                equal=equal&&d::Value::NotDistinctFrom(actual.Collection().GetValue(col,row),expected.Collection().GetValue(col,candidate));
            if(equal){matched[candidate]=true;found=true;break;}
        }
        check(found,"native aggregate result multiset matches independent SQL");
    }
}
void native_scalars(Fixture &f){
    auto rule=f.rule();const Rows rows{{d::Value(d::LogicalType::INTEGER),1},{2,3},{2,3},{4,5}};
    const std::vector<std::pair<Expr,std::vector<std::string>>> cases{
        {planning_node<c::IsNull>(f.b),{"false","false","false","false"}},
        {planning_node<c::IsNotNull>(f.b),{"true","true","true","true"}},
        {planning_node<c::Coalesce>(c::Expression::Children{null(),f.a,null(),f.b,number(8)}),{"1","2","2","4"}},
        {f.compiler.bind_equality(planning_node<c::EqualNullSafe>(null(),f.a)),{"true","false","false","false"}},
        {f.compiler.bind_comparison(planning_node<c::GreaterThan>(f.a,null())),{"NULL","NULL","NULL","NULL"}},
        {planning_node<c::Not>(literal(d::Value(d::LogicalType::BOOLEAN))),{"NULL","NULL","NULL","NULL"}}};
    for(const auto &entry:cases){auto original=project(entry.first,f.leaf);auto result=rule->apply(original);
        check(execute_branch(f,original,f.leaf,rows)==entry.second&&execute_branch(f,result,f.leaf,rows)==entry.second,
            "native scalar Tasks match fixed NULL/duplicate values independently of rewriting");}
    for(bool legacy:{false,true}){c::NullPropagation::Options options;options.legacy_null_in_empty_behavior=legacy;for(bool empty:{false,true}){
        auto in=f.compiler.bind_in(planning_node<c::In>(null(),empty?c::Expression::Children{}:c::Expression::Children{f.a},legacy));auto original=project(in,f.leaf);
        const std::vector<std::string> expected(rows.size(),empty&&!legacy?"false":"NULL");
        check(execute_branch(f,original,f.leaf,rows)==expected&&execute_branch(f,f.rule(options)->apply(original),f.leaf,rows)==expected,"native IN Tasks match fixed NULL/empty legacy truth values");}}
}
void native_aggregates(Fixture &f){
    auto g=attr("g"),v=attr("v",false);auto leaf=planning_node<c::LocalRelation>(Attrs{g,v});
    auto count_null=lemo::bind_native_count(f.connection,null())->to_aggregate_expression();auto count_value=lemo::bind_native_count(f.connection,v)->to_aggregate_expression();auto star=lemo::bind_native_count_star(f.connection)->to_aggregate_expression();
    const auto random = planning_node<c::ApplyFunctionExpression>(
        lemo::bind_native_scalar_function(f.connection, "main", "random", {}), c::Expression::Children{});
    const Expr volatile_nonnull = planning_node<c::IsNull>(random);
    const auto safe_filter = f.compiler.bind_comparison(planning_node<c::GreaterThan>(v, number(1)));
    const auto volatile_argument = lemo::bind_native_count(f.connection, volatile_nonnull)->to_aggregate_expression();
    const auto volatile_filter = lemo::bind_native_count(f.connection, null())->to_aggregate_expression(false, volatile_nonnull);
    const auto retained_filter = lemo::bind_native_count(f.connection, v)->to_aggregate_expression(false, volatile_nonnull);
    // These direct native plans deliberately bypass analyzer rejection; they
    // verify standalone rule qualification, not default SQL acceptance.
    std::vector<std::pair<Expr,std::string>> counts{{count_null,"count(NULL::INTEGER)"},{count_value,"count(v)"},
        {star,"count(*)"},{volatile_argument,"count(*)"},{volatile_filter,"count(NULL::INTEGER)"},{retained_filter,"count(NULL::INTEGER)"}};
    for (bool distinct : {false, true})
        counts.push_back({lemo::bind_native_count(f.connection, null())->to_aggregate_expression(distinct, safe_filter),"count(NULL::INTEGER)"});
    counts.push_back({lemo::bind_native_count(f.connection, v)->to_aggregate_expression(true),"count(DISTINCT v)"});
    for(bool grouped:{false,true})for(const auto &entry:counts){
        const auto &count=entry.first;
        c::Aggregate::AggregateList outputs;if(grouped)outputs.push_back(g);outputs.push_back(planning_node<c::Alias>(count,"n"));
        auto original=planning_node<c::Aggregate>(grouped?c::Expression::Children{g}:c::Expression::Children{},outputs,leaf);
        auto optimized=planning_cast<const c::Aggregate>(f.rule()->apply(original));
        for(bool empty:{false,true}){auto input=std::string("SELECT * FROM (VALUES (0::INTEGER,1::INTEGER),(0,2),(1,3),(1,3)) t(g,v)")+(empty?" WHERE false":"");
            auto before=execute_grouped(f.connection,original,input),after=execute_grouped(f.connection,optimized,input);
            auto reference=f.connection.Query("SELECT "+std::string(grouped?"g, ":"")+entry.second+
                " AS n FROM ("+input+") t"+(grouped?" GROUP BY g":""));
            same_rows(*before,*reference);same_rows(*after,*reference);
        }
    }
    // This nonconstant duplicate input distinguishes DISTINCT from ordinary COUNT.
    const auto distinct_count = lemo::bind_native_count(f.connection, v)->to_aggregate_expression(true);
    const auto distinct_plan = planning_node<c::Aggregate>(c::Expression::Children{},
        c::Aggregate::AggregateList{planning_node<c::Alias>(distinct_count, "n")}, leaf);
    const auto ordinary_plan = planning_node<c::Aggregate>(c::Expression::Children{},
        c::Aggregate::AggregateList{planning_node<c::Alias>(count_value, "n")}, leaf);
    const std::string duplicate_input = "SELECT * FROM (VALUES (0::INTEGER,1::INTEGER),(0,2),(1,3),(1,3)) t(g,v)";
    const auto ordinary_result = execute_grouped(f.connection, ordinary_plan, duplicate_input);
    const auto distinct_result = execute_grouped(f.connection, distinct_plan, duplicate_input);
    check(ordinary_result->Collection().GetValue(0, 0).GetValue<int64_t>() == 4 &&
        distinct_result->Collection().GetValue(0, 0).GetValue<int64_t>() == 3,
        "native fixture really consumes DISTINCT rather than merely comparing two ordinary counts");
    const auto bad = f.compiler.bind_cast(planning_node<c::Cast>(literal(d::Value("bad")), d::LogicalType::INTEGER));
    const auto filter = f.compiler.bind_comparison(planning_node<c::GreaterThan>(bad, number(0)));
    const auto fallible = lemo::bind_native_count(f.connection, null())->to_aggregate_expression(false, filter);
    const auto original = planning_node<c::Aggregate>(c::Expression::Children{},
        c::Aggregate::AggregateList{planning_node<c::Alias>(fallible, "n")}, leaf);
    const auto retained = planning_cast<const c::Aggregate>(f.rule()->apply(original));
    check(retained == original, "throwable Count(NULL) FILTER is not removed before native aggregation");
    for (const auto &plan : {original, retained}) {
        bool conversion = false;
        try { (void)execute_grouped(f.connection, plan, "SELECT 0::INTEGER AS g, 1::INTEGER AS v"); }
        catch (const d::Exception &error) {
            conversion = d::ErrorData(error).Type() == d::ExceptionType::CONVERSION &&
                std::string(error.what()).find("bad") != std::string::npos;
        }
        check(conversion, "retained native aggregate FILTER reports its actual bad-string CONVERSION error");
    }

}
} // namespace
int main(int argc, char **argv){lemo::test::initialize_planner_conf();try{
    if (argc == 2 && std::string(argv[1]) == "--null-safe-operand-errors") {
        lemo::test::physical::owner_run([] { Fixture f; null_safe_operand_errors(f); });
        return 0;
    }
    lemo::test::physical::owner_run([]{Fixture f;scalar_shapes(f);count_and_window(f);count_elimination_qualification(f);in_shapes(f);source_in_batch(f);window_and_subquery_qualification(f);subquery_expression_error_qualification(f);null_probe_qualification(f);scalar_elimination_qualification(f);native_scalars(f);native_aggregates(f);});std::cout<<"NullPropagation source branches and native scalar/aggregate plans passed\n";}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
