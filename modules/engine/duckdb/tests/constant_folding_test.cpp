#include "../../../../tests/planning_fixture.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/constant_folding.hpp"
#include "lemo/catalyst/optimizer/simplify_conditionals.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/common/cancellation.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>

namespace {
namespace c = lemo::catalyst;
namespace d = duckdb;
using lemo::test::planning_node;
using lemo::test::planning_cast;
namespace e=lemo::execution;
using Expr = c::Expression::Ptr;
using Plan = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); } catch (const std::exception &e) {
        if (std::string(e.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected refusal: " + text);
}
Expr lit(d::Value value) { return planning_node<c::Literal>(std::move(value)); }
Expr number(int n) { return lit(d::Value::INTEGER(n)); }
Expr null_value(const d::LogicalType &type) { return lit(d::Value(type)); }
Plan project(Expr e, Plan child = planning_node<c::OneRowRelation>()) {
    return planning_node<c::Project>(c::Project::ProjectList{planning_node<c::Alias>(e, "out")}, child);
}
Expr result(const Plan &plan) {
    return planning_cast<const c::Alias>(
        planning_cast<const c::Project>(plan)->project_list()[0])->child();
}
class Executor final:public c::RuleExecutor<c::LogicalPlan> {
    using Stored=c::FieldCodec<c::ConstantFolding::Evaluator>::Stored;
    struct GCArgs{std::tuple<Stored,bool,bool> fields;};friend struct c::NodeFactory<Executor>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::ConstantFolding::Evaluator evaluator,bool enabled=true,bool fixed=false){return {{c::FieldCodec<c::ConstantFolding::Evaluator>::store(access,std::move(evaluator)),enabled,fixed}};}
public:
    Executor(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "ConstantFoldingFixture";}
    std::vector<Batch> batches()const override{auto access=c::CurrentAccess::get();std::vector<Batch::RulePtr> rules;if(fields_.get<1>())rules.push_back(planning_node<c::ConstantFolding>(c::FieldRead<Stored>::read(access,fields_.get<0>())));return {{"Constant Folding",fields_.get<2>()?fixed_point(50):once,std::move(rules)}};}
private:c::PlanningFields<Stored,bool,bool> fields_;
};
class ConditionalExecutor final:public c::RuleExecutor<c::LogicalPlan> {
    using Evaluation=c::FieldCodec<c::ConstantFolding::Evaluator>::Stored;
    using Equality=c::FieldCodec<c::SimplifyConditionals::EqualityFactory>::Stored;
    struct GCArgs{std::tuple<Evaluation,Equality> fields;};friend struct c::NodeFactory<ConditionalExecutor>;
    static GCArgs prepare(e::PlanningOwnerAccess &access,c::ConstantFolding::Evaluator evaluator,c::SimplifyConditionals::EqualityFactory equality){return {{c::FieldCodec<c::ConstantFolding::Evaluator>::store(access,std::move(evaluator)),c::FieldCodec<c::SimplifyConditionals::EqualityFactory>::store(access,std::move(equality))}};}
public:
    ConditionalExecutor(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:RuleExecutor(access),fields_(std::move(args.fields)){}
    void Trace(cppgc::Visitor *visitor)const override{RuleExecutor::Trace(visitor);fields_.Trace(visitor);}
protected:
    std::string name()const override{return "NativeConditionalBatchFixture";}
    std::vector<Batch> batches()const override{auto access=c::CurrentAccess::get();return {{"Conditional expressions",fixed_point(10),{planning_node<c::ConstantFolding>(c::FieldRead<Evaluation>::read(access,fields_.get<0>())),planning_node<c::SimplifyConditionals>(c::FieldRead<Equality>::read(access,fields_.get<1>()))}}};}
private:c::PlanningFields<Evaluation,Equality> fields_;
};
class Observations final:public e::PlanningHeapObject {
    struct GCArgs{std::tuple<size_t,bool> fields;};friend struct c::NodeFactory<Observations>;
    static GCArgs prepare(e::PlanningOwnerAccess &){return {{0,false}};}
public:
    Observations(e::PlanningOwnerAccess &access,GCArgs &&args)noexcept:PlanningHeapObject(access),fields_(std::move(args.fields)){}
    size_t &calls()const{return fields_.get<0>();}bool &observed_fresh()const{return fields_.get<1>();}
    void Trace(cppgc::Visitor *visitor)const override{PlanningHeapObject::Trace(visitor);fields_.Trace(visitor);}
private:mutable c::PlanningFields<size_t,bool> fields_;
};
using Capture=std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>,c::LogicalPlan::Attributes,e::PlanningBorrow<const Observations>>;
auto compiler_for(const Capture &capture){return lemo::CatalystExpressionCompiler(*std::get<0>(capture).get().get(),c::AttributeSeq(std::get<1>(capture)));}
void run() {
    d::DuckDB database(nullptr);
    auto connection_owner=lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    d::Connection &connection=*connection_owner.get();
    auto a = planning_node<c::AttributeReference>("a", d::LogicalType::INTEGER);
    auto p = planning_node<c::AttributeReference>("p", d::LogicalType::BOOLEAN);
    auto text = planning_node<c::AttributeReference>("text", d::LogicalType::VARCHAR);
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({a, p, text}));
    auto observations=planning_node<Observations>();auto &calls=observations->calls();auto access=c::CurrentAccess::get();
    const Capture captures{c::qualify_native(connection_owner),{a,p,text},observations};
    auto evaluator=c::ConstantFolding::Evaluator::make(access,captures,[](e::PlanningOwnerAccess &,const Capture &capture,const Expr &expression)->c::ConstantEvaluation{++std::get<2>(capture)->calls();return compiler_for(capture).evaluate_for_folding(expression);});
    auto rule=planning_node<c::ConstantFolding>(evaluator);
    auto simplify = [&](const Expr &expression) { return result(rule->apply(project(expression))); };
    auto equal_value = [&](const Expr &expression, const d::Value &expected) {
        auto simplified = simplify(expression);
        auto folded = planning_cast<const c::Literal>(simplified);
        if (!folded || !d::Value::NotDistinctFrom(folded->value(), expected))
            throw std::runtime_error("folded native value differs: " + expression->tree_string() +
                "expected: " + expected.ToString() + ", actual: " + simplified->tree_string());
    };
    {
        const auto input = planning_node<c::AttributeReference>("measure", d::LogicalType::DOUBLE);
        const auto decimal = compiler.bind_cast(planning_node<c::Cast>(
            lit(d::Value("1.2")), d::LogicalType::DECIMAL(2, 1)));
        const auto original = lemo::bind_native_binary_arithmetic(
            connection, planning_node<c::Multiply>(input, decimal));
        check(original->resolved() && bool(planning_cast<const c::Cast>(original->right())),
            "mixed DOUBLE and DECIMAL has a qualified operand conversion");
        const auto bind = c::ConstantFolding::BinaryBinder::make(access, captures,
            [](e::PlanningOwnerAccess &, const Capture &capture, c::PlanningBorrow<const c::BinaryArithmetic> request) {
                return lemo::bind_native_binary_arithmetic(*std::get<0>(capture).get().get(), request);
            });
        const auto evaluate = c::ConstantFolding::Evaluator::make(access, captures,
            [](e::PlanningOwnerAccess &, const Capture &capture, const Expr &expression) {
                return compiler_for(capture).evaluate_for_folding(expression);
            });
        const auto folding = planning_node<c::ConstantFolding>(evaluate, true, bind);
        const auto folded = planning_cast<const c::BinaryArithmetic>(result(folding->apply(project(original))));
        const auto factor = folded ? planning_cast<const c::Literal>(folded->right()) : nullptr;
        check(folded && folded->resolved() && folded->binding_matches_input() && factor &&
            d::Value::NotDistinctFrom(factor->value(), d::Value::DOUBLE(1.2)),
            "a folded operand acquires a valid binding without restoring its cast");
        const auto no_binder = planning_node<c::ConstantFolding>(evaluate);
        const auto fallback = planning_cast<const c::BinaryArithmetic>(result(no_binder->apply(project(original))));
        check(fallback && fallback->resolved() && fallback->fast_equals(*original),
            "without a binder folding keeps the original valid expression");
        const auto changed = planning_cast<const c::BinaryArithmetic>(
            folded->with_new_children({folded->left(), lit(d::Value::DOUBLE(2.0))}));
        check(changed && !changed->binding_matches_input(), "the refreshed binding rejects a different literal");
    }
    auto bad_cast = [&] { return compiler.bind_cast(planning_node<c::Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER)); };
    auto coalesce = [](c::Expression::Children children) { return planning_node<c::Coalesce>(std::move(children)); };
    auto literal = number(7);
    check(simplify(literal) == literal && calls == 0, "literal bypass avoids evaluation/allocation");
    auto cast = compiler.bind_cast(planning_node<c::Cast>(lit(d::Value("42")), d::LogicalType::INTEGER));
    equal_value(cast, d::Value::INTEGER(42));
    auto try_cast = compiler.bind_cast(planning_node<c::Cast>(lit(d::Value("bad")), d::LogicalType::INTEGER, c::CastMode::Try));
    equal_value(coalesce({try_cast, number(3)}), d::Value::INTEGER(3));
    equal_value(planning_node<c::IsNull>(null_value(d::LogicalType::INTEGER)), d::Value::BOOLEAN(true));
    equal_value(planning_node<c::IsNotNull>(null_value(d::LogicalType::INTEGER)), d::Value::BOOLEAN(false));
    equal_value(planning_node<c::Not>(null_value(d::LogicalType::BOOLEAN)), d::Value(d::LogicalType::BOOLEAN));
    auto bound_equal = compiler.bind_comparison(planning_node<c::EqualTo>(number(1), number(1)));
    equal_value(bound_equal, d::Value::BOOLEAN(true));
    auto partial = coalesce({a, cast});
    auto partially_folded = planning_cast<const c::Coalesce>(simplify(partial));
    check(partially_folded && partially_folded->children()[0] == a &&
        planning_cast<const c::Literal>(partially_folded->children()[1]), "nonfoldable parent folds its constant child");
    auto safe_short_circuit = planning_node<c::If>(c::Literal::true_literal(), number(7), bad_cast());
    const size_t before_short_circuit = calls;
    equal_value(safe_short_circuit, d::Value::INTEGER(7));
    check(calls == before_short_circuit + 1 && !safe_short_circuit->false_value()->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE),
        "foldable conditional evaluates whole expression once, without pre-evaluating unreachable child");
    equal_value(coalesce({number(9), bad_cast()}), d::Value::INTEGER(9));
    auto whole_bad = planning_node<c::If>(compiler.bind_cast(planning_node<c::Cast>(lit(d::Value("bad")), d::LogicalType::BOOLEAN)), number(7), number(8));
    rejects([&] { simplify(whole_bad); }, "Could not convert");
    auto failed = bad_cast();
    auto conditional = planning_node<c::If>(p, failed, number(7));
    const size_t before_failure = calls;
    check(simplify(conditional) == conditional && failed->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE).has_value(),
        "nonfoldable conditional retains native conversion failure and adds source tag");
    check(calls == before_failure + 1, "failing branch is attempted exactly once");
    check(simplify(conditional) == conditional && calls == before_failure + 1,
        "failed-evaluation tag prevents repeated evaluation in a new plan");
    // Tag precedence applies outside the original conditional too, as in source.
    check(simplify(failed) == failed, "failed tag is persistent expression metadata");
    auto direct_bad = bad_cast();
    rejects([&] { simplify(direct_bad); }, "Could not convert");
    check(!direct_bad->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE), "unconditional failure propagates without tag");
    auto inner_predicate_bad = compiler.bind_cast(planning_node<c::Cast>(lit(d::Value("bad")), d::LogicalType::BOOLEAN));
    auto conditional_predicate = planning_node<c::If>(planning_node<c::And>(p, inner_predicate_bad), number(7), number(8));
    check(simplify(conditional_predicate) == conditional_predicate &&
        inner_predicate_bad->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE),
        "source marks all children of nonfoldable conditional, including predicate, conditional");
    auto tagged = planning_node<c::If>(p, cast, number(8));
    tagged->set_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE, std::monostate{});
    auto tagged_result = planning_cast<const c::If>(simplify(tagged));
    check(planning_cast<const c::Literal>(tagged_result->true_value()) != nullptr,
        "nonfoldable conditional case precedes tag guard");
    auto safe_array = planning_node<c::CreateArray>(c::Expression::Children{a, number(4)});
    auto size = planning_node<c::Size>(safe_array);
    size->set_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE, std::monostate{});
    const size_t before_size = calls;
    equal_value(size, d::Value::INTEGER(2));
    check(calls == before_size, "source safe structural array length shortcut precedes tag guard and needs no evaluator");
    auto unsafe_element = compiler.bind_cast(planning_node<c::Cast>(text, d::LogicalType::INTEGER));
    auto unsafe_size = planning_node<c::Size>(planning_node<c::CreateArray>(c::Expression::Children{unsafe_element}));
    check(simplify(unsafe_size) == unsafe_size, "native throwing CAST cannot be removed using Spark's non-ANSI shortcut");
    auto safe_element = compiler.bind_cast(planning_node<c::Cast>(text, d::LogicalType::INTEGER, c::CastMode::Try));
    equal_value(planning_node<c::Size>(planning_node<c::CreateArray>(c::Expression::Children{safe_element})), d::Value::INTEGER(1));
    auto dynamic_map = planning_node<c::CreateMap>(c::Expression::Children{a, number(1)});
    auto map_size = planning_node<c::Size>(dynamic_map);
    check(simplify(map_size) == map_size, "native MAP NULL-key validation cannot be removed by a structural cardinality shortcut");
    auto duplicate_map = planning_node<c::CreateMap>(c::Expression::Children{number(1), number(2), number(1), number(3)});
    rejects([&] { simplify(planning_node<c::Size>(duplicate_map)); }, "unique");
    auto map = planning_node<c::CreateMap>(c::Expression::Children{number(1), number(2)});
    auto &observed_fresh=observations->observed_fresh();using Fresh=std::tuple<Capture,Expr>;
    auto fresh_evaluator=c::ConstantFolding::Evaluator::make(access,Fresh{captures,map},[](e::PlanningOwnerAccess &,const Fresh &capture,const Expr &expression)->c::ConstantEvaluation{const auto &base=std::get<0>(capture);const auto &original=std::get<1>(capture);std::get<2>(base)->observed_fresh()=expression!=original&&expression->fast_equals(*original);return compiler_for(base).evaluate_for_folding(expression);});
    auto fresh_rule=planning_node<c::ConstantFolding>(fresh_evaluator);
    check(planning_cast<const c::Literal>(result(fresh_rule->apply(project(map)))) && observed_fresh,
        "stateful expression is copied before native evaluation");
    const auto struct_type = d::LogicalType::STRUCT({{"x", d::LogicalType::INTEGER}});
    auto annotations = c::TypeAnnotations::struct_type(struct_type, {{"x", d::LogicalType::INTEGER, false, {}, {}}});
    Expr struct_null = planning_node<c::Literal>(d::Value(struct_type), annotations);
    auto annotated_fold = simplify(coalesce({struct_null, struct_null}));
    check(c::same_type_annotations(annotated_fold->type_annotations(), annotations), "folding preserves nested annotations on literal result");
    auto local_empty = planning_node<c::LocalLimit>(number(0), project(number(1)));
    auto local_scalar = planning_node<c::ScalarSubquery>(local_empty);
    check(simplify(local_scalar) == local_scalar, "local partition bound is not a zero-global-row proof");
    auto empty = planning_node<c::GlobalLimit>(number(0), local_empty);
    auto scalar = planning_node<c::ScalarSubquery>(empty);
    equal_value(scalar, d::Value(d::LogicalType::INTEGER));
    auto nonempty = planning_node<c::ScalarSubquery>(project(number(1)));
    check(simplify(nonempty) == nonempty, "nonempty scalar subquery is not executed by constant folder");
    auto count_bug = planning_node<c::ScalarSubquery>(empty, c::Expression::Children{}, c::ExprId::new_expr_id(),
        c::Expression::Children{}, nullptr, true);
    check(simplify(count_bug) == count_bug, "source COUNT bug guard precedes zero-row substitution");
    auto unguarded=planning_node<c::ConstantFolding>(evaluator,false);
    check(planning_cast<const c::Literal>(result(unguarded->apply(project(count_bug)))) != nullptr,
        "captured COUNT guard option independently controls its source branch");
    auto comparison = compiler.bind_comparison(planning_node<c::EqualTo>(scalar, number(1)));
    auto folded_same_pass = result(planning_node<Executor>(evaluator)->execute(project(comparison)));
    check(planning_cast<const c::Literal>(folded_same_pass) && folded_same_pass->nullable(),
        "SPARK-53360: retry newly foldable parent after zero-row subquery replacement in same pass");
    auto scalar_conditional = coalesce({planning_node<c::ScalarSubquery>(empty), number(9)});
    auto one_pass = result(planning_node<Executor>(evaluator)->execute(project(scalar_conditional)));
    check(planning_cast<const c::Coalesce>(one_pass) != nullptr,
        "source nonfoldable conditional maps children without immediate whole-expression retry");
    auto fixed = result(planning_node<Executor>(evaluator,true,true)->execute(project(scalar_conditional)));
    check(planning_cast<const c::Literal>(fixed)->value() == d::Value::INTEGER(9),
        "real FixedPoint consumes later conditional folding");
    auto original = project(cast);
    check(planning_node<Executor>(evaluator,false)->execute(original) == original, "optional rule exclusion leaves valid original plan");
    auto ineligible = planning_node<c::GetArrayItem>(planning_node<c::CreateArray>(c::Expression::Children{number(1)}), number(0), true);
    check(ineligible->foldable() && simplify(ineligible) == ineligible &&
        !ineligible->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE), "native lambda/invoke ineligibility is distinct from evaluation failure");
    auto missing=planning_node<c::ConstantFolding>(c::ConstantFolding::Evaluator{});
    rejects([&] { missing->apply(project(cast)); }, "requires native constant evaluation");
    auto invalid_type=planning_node<c::ConstantFolding>(c::ConstantFolding::Evaluator::make(access,std::tuple<>{},[](e::PlanningOwnerAccess &,const std::tuple<> &,const Expr &)->c::ConstantEvaluation{return c::ConstantEvaluation::evaluated(d::Value("wrong"));}));
    rejects([&] { invalid_type->apply(project(cast)); }, "result type differs");
    for (int failure_kind = 0; failure_kind < 3; ++failure_kind) {
        auto expression = bad_cast();
        auto fatal_evaluator=c::ConstantFolding::Evaluator::make(access,failure_kind,[](e::PlanningOwnerAccess &,const int &kind,const Expr &)->c::ConstantEvaluation{if(kind==0)throw lemo::Cancelled();if(kind==1)throw std::bad_alloc();throw std::logic_error("binding contract failure");});
        auto fatal=planning_node<c::ConstantFolding>(fatal_evaluator);
        bool propagated = false;
        try { fatal->apply(project(planning_node<c::If>(p, expression, number(1)))); }
        catch (const lemo::Cancelled &) { propagated = failure_kind==0; }
        catch (const std::bad_alloc &) { propagated = failure_kind==1; }
        catch (const std::logic_error &error) {
            propagated=failure_kind==2 && std::string(error.what())=="binding contract failure";
        }
        check(propagated && !expression->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE),
            "cancellation, OOM and binding errors propagate even inside conditional");
    }
    rejects([&] { rule->apply(nullptr); }, "null constant folding");
    c::AnalysisHelperContext::TestingScope testing(true);
    c::AnalysisHelperContext::mark_in_analyzer([&] { rejects([&] { rule->apply(project(cast)); }, "transform method called in Analyzer"); });

    // Real native execution of a deferred failure on a safe and an unsafe row.
    d::DataChunk input;
    input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER, d::LogicalType::BOOLEAN, d::LogicalType::VARCHAR});
    input.SetChildCardinality(1);
    input.data[0].SetValue(0, d::Value::INTEGER(1));
    input.data[1].SetValue(0, d::Value::BOOLEAN(false));
    input.data[2].SetValue(0, d::Value("valid"));
    auto native = compiler.compile(conditional);
    d::Vector output(d::LogicalType::INTEGER);
    auto execute = [&] { connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *native); executor.ExecuteExpression(input, output);
    }); };
    execute();
    check(output.GetValue(0) == d::Value::INTEGER(7), "deferred failure is skipped by native runtime on unreachable branch");
    input.data[1].SetValue(0, d::Value::BOOLEAN(true));
    rejects(execute, "Could not convert");
    // Retaining native map validation is observable even with known length.
    input.data[0].SetValue(0, d::Value(d::LogicalType::INTEGER));
    auto native_map_size = compiler.compile(simplify(map_size));
    rejects([&] { connection.context->RunFunctionInTransaction([&] {
        d::ExpressionExecutor executor(*connection.context, *native_map_size); executor.ExecuteExpression(input, output);
    }); }, "NULL");
    auto discarded_bad = bad_cast();
    auto original_case = planning_node<c::CaseWhen>(c::CaseWhen::Branches{
        {c::Literal::false_literal(), discarded_bad}, {p, number(7)}}, number(7));
    auto original_plan = project(original_case);
    auto equality=c::SimplifyConditionals::EqualityFactory::make(access,captures,[](e::PlanningOwnerAccess &,const Capture &capture,const Expr &left,const Expr &right)->e::PlanningBorrow<const c::EqualNullSafe>{return planning_cast<const c::EqualNullSafe>(compiler_for(capture).bind_comparison(planning_node<c::EqualNullSafe>(left,right)));});
    auto combined=planning_node<ConditionalExecutor>(evaluator,equality);
    auto optimized_plan = combined->execute(original_plan);
    auto combined_literal = planning_cast<const c::Literal>(result(optimized_plan));
    check(combined_literal && combined_literal->value() == d::Value::INTEGER(7) &&
        discarded_bad->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE) &&
        optimized_plan->output()[0]->expr_id() == original_plan->output()[0]->expr_id(),
        "real FixedPoint composes native folding and source conditional simplification without changing output identity");
    auto before_native = compiler.compile(original_case), after_native = compiler.compile(result(optimized_plan));
    for (const auto &condition_value : {d::Value::BOOLEAN(true), d::Value::BOOLEAN(false), d::Value(d::LogicalType::BOOLEAN)}) {
        input.data[1].SetValue(0, condition_value);
        d::Vector before_output(d::LogicalType::INTEGER), after_output(d::LogicalType::INTEGER);
        connection.context->RunFunctionInTransaction([&] {
            d::ExpressionExecutor before_executor(*connection.context, *before_native);
            d::ExpressionExecutor after_executor(*connection.context, *after_native);
            before_executor.ExecuteExpression(input, before_output);
            after_executor.ExecuteExpression(input, after_output);
        });
        check(before_output.GetValue(0) == d::Value::INTEGER(7) && before_output.GetValue(0) == after_output.GetValue(0),
            "combined native batch preserves three-valued conditional result and unreachable-error behavior");
    }

    {
        auto membership=compiler.bind_in_set(planning_node<c::InSet>(number(1),
            c::LiteralValueSet({d::Value::INTEGER(1),d::Value(d::LogicalType::INTEGER)})));
        equal_value(membership,d::Value::BOOLEAN(true));
        auto null_membership=compiler.bind_in_set(planning_node<c::InSet>(number(2),
            c::LiteralValueSet({d::Value::INTEGER(1),d::Value(d::LogicalType::INTEGER)})));
        equal_value(null_membership,d::Value(d::LogicalType::BOOLEAN));
        auto disabled=planning_node<Executor>(evaluator,false)->execute(project(membership));
        check(result(disabled)==membership && compiler.evaluate_constant(membership).GetValue<bool>(),
            "disabled ConstantFolding preserves a valid native InSet description");
        auto dependent=compiler.bind_in_set(planning_node<c::InSet>(a,c::LiteralValueSet({d::Value::INTEGER(1)})));
        check(simplify(dependent)->fast_equals(*dependent),"input-dependent InSet is not replaced by a planner constant");
        auto failing=compiler.bind_in_set(planning_node<c::InSet>(bad_cast(),c::LiteralValueSet({d::Value::INTEGER(1)})));
        rejects([&]{simplify(failing);},"Could not convert");
        auto conditional=simplify(planning_node<c::If>(p,failing,c::Literal::true_literal()));
        check(conditional->find([](const Expr &node){return node->get_tag_value(c::ConstantFolding::FAILED_TO_EVALUATE).has_value();})!=nullptr,
            "conditional InSet failure uses source ConstantFolding deferred-error tags");
    }

    {
        c::StatisticsOptions options;options.constant_evaluator=evaluator;
        auto native_limit=compiler.bind_cast(planning_node<c::Cast>(lit(d::Value("2")),d::LogicalType::INTEGER));
        auto one=planning_node<c::OneRowRelation>();
        check(planning_node<c::GlobalLimit>(native_limit,one)->stats(options)==c::Statistics(16,2),
            "statistics row boundary evaluates native constant with same engine provider as ConstantFolding");
        rejects([&]{planning_node<c::Offset>(bad_cast(),one)->stats(options);},"Could not convert");
        options.cbo_enabled=true;
        auto known=planning_node<c::GlobalLimit>(number(2),one);
        auto alias=planning_node<c::Alias>(native_limit,"native_constant_alias");
        auto stats=planning_node<c::Project>(c::Project::ProjectList{alias},known)->stats(options);
        auto column=stats.attribute_stats.get(*alias->to_attribute());
        check(stats.size_in_bytes==24 && stats.row_count==2 && column && column->distinct_count==1 && column->min==d::Value::INTEGER(2),
            "CBO alias statistics are produced by real native constant Cast evaluation");
        auto empty=planning_node<c::GlobalLimit>(number(0),one);
        auto invalid_alias=planning_node<c::Alias>(bad_cast(),"invalid_constant");
        rejects([&]{planning_node<c::Project>(c::Project::ProjectList{invalid_alias},empty)->stats(options);},"Could not convert");
    }

}
}
int main() {
    lemo::test::initialize_planner_conf();try {lemo::test::physical::owner_run([]{run();}); std::cout << "ConstantFolding source traversal, native evaluation and deferred failures passed\n"; }
    catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
