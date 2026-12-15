#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "../../../../tests/planning_fixture.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include "lemo/catalyst/optimizer/collapse_project.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/main/client_context.hpp>
#include <iostream>
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
namespace {
namespace c = lemo::catalyst; namespace d = duckdb;
using Expr = c::Expression::Ptr; using Plan = c::LogicalPlan::Ptr; using Names = c::CollapseProject::NamedList;
template<class T, class... Args> auto make(Args &&...args) { return lemo::test::planning_node<T>(std::forward<Args>(args)...); }
template<class T, class U> auto cast(const c::PlanningBorrow<U> &value) { return lemo::test::planning_cast<T>(value); }
void check(bool b, const char *message) { if (!b) throw std::runtime_error(message); }
Expr number(int n) { return make<c::Literal>(d::Value::INTEGER(n)); }
Expr cost(Expr e) { return make<c::Coalesce>(c::Expression::Children{e, number(1)}); }
// Same descriptor as the upstream suite: no executable Python function.
void python_cost_contracts() {
    using Conf=lemo::sql::internal::SQLConf;
    auto conf=std::make_shared<Conf>();
    Conf::with_existing_conf(conf,[&] {
        auto a=make<c::AttributeReference>("udf_input",d::LogicalType::INTEGER);
        const auto udf=[&](Expr input) {
            return make<c::NativeScalarUDF>("udf",c::PlanningBorrow<const c::NativeScalarFunction>{},
                c::AnnotatedType(d::LogicalType::INTEGER),c::Expression::Children{input},true);
        };
        auto cheap=udf(a),expensive=udf(cost(a));
        check(c::CollapseProject::is_cheap(cheap) && !c::CollapseProject::is_cheap(expensive),
            "default source UDF cost guard recurses through arguments");
        conf->set_conf_string("spark.sql.optimizer.avoidCollapseUDFWithExpensiveExpr","false");
        check(c::CollapseProject::is_cheap(expensive) && !c::CollapseProject::is_cheap(cost(a)),
            "disabled UDF cost guard preserves the Python-specific exception without making all calls cheap");
    });
}
class Volatile final : public c::UnaryExpression {
public:
private:
    struct GCArgs { PreparedOrigin origin; c::UnaryLike<c::Expression>::PreparedChildren children; std::tuple<> fields; };
    friend struct lemo::catalyst::NodeFactory<Volatile>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Expr child) {
        auto origin = capture_origin();
        return {std::move(origin), prepare_children(access, {std::move(child)}), {}};
    }
public:
    Volatile(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { UnaryExpression::Trace(visitor); fields_.Trace(visitor); }
    bool deterministic() const override { return false; }
    d::LogicalType data_type() const override { return child()->data_type(); }
    std::string node_name() const override { return "CollapseVolatileFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    bool same_parameters(const c::Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Expr copy_with_children(Children children) const override { return make<Volatile>(children.at(0)); }
private:
    c::PlanningFields<> fields_;
};
class Executor final : public c::RuleExecutor<c::LogicalPlan> {
    struct GCArgs { std::tuple<c::CollapseProjectOptionsStored, bool> fields; };
    friend struct lemo::catalyst::NodeFactory<Executor>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::CollapseProjectOptions options, bool enabled = true) {
        return {{c::FieldCodec<c::CollapseProjectOptions>::store(access, std::move(options)), enabled}};
    }
public:
    Executor(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : RuleExecutor(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { RuleExecutor::Trace(visitor); fields_.Trace(visitor); }
protected:
    std::string name() const override { return "CollapseProjectBatchFixture"; }
    std::vector<Batch> batches() const override {
        auto access = c::CurrentAccess::get();
        auto options = c::FieldRead<c::CollapseProjectOptionsStored>::read(access, fields_.get<0>());
        const auto enabled = fields_.get<1>();
        std::vector<c::PlanningBorrow<const c::Rule<c::LogicalPlan>>> rules;
        if (enabled) rules.push_back(make<c::CollapseProject>(options));
        return {{"CollapseProject", once, std::move(rules)}};
    }
private:
    c::PlanningFields<c::CollapseProjectOptionsStored, bool> fields_;
};
c::CollapseProjectOptions services(const lemo::NativePlanningConnection &lease, c::LogicalPlan::Attributes attributes) {
    auto access = c::CurrentAccess::get();
    using Captures = std::tuple<c::QualifiedNative<lemo::NativePlanningConnection>, c::LogicalPlan::Attributes>;
    const Captures captures{c::qualify_native(lease), std::move(attributes)};
    c::CollapseProjectOptions options;
    options.constant_evaluator = decltype(options.constant_evaluator)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &values, const Expr &e) {
            return lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(), c::AttributeSeq(std::get<1>(values))).evaluate_for_folding(e);
        });
    options.equality = decltype(options.equality)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &values, const Expr &l, const Expr &r) {
            return access.cast<const c::EqualTo>(lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(), c::AttributeSeq(std::get<1>(values))).bind_comparison(make<c::EqualTo>(l, r)));
        });
    options.null_safe_equality = decltype(options.null_safe_equality)::make(access, captures,
        [](c::PlanningOwnerAccess &access, const Captures &values, const Expr &l, const Expr &r) {
            return access.cast<const c::EqualNullSafe>(lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(), c::AttributeSeq(std::get<1>(values))).bind_comparison(make<c::EqualNullSafe>(l, r)));
        });
    options.map_keys = decltype(options.map_keys)::make(access, captures,
        [](c::PlanningOwnerAccess &, const Captures &values, const c::CreateMap &map, const Expr &key) {
            return lemo::CatalystExpressionCompiler(*std::get<0>(values).get().get(), c::AttributeSeq(std::get<1>(values))).map_lookup_rewrite_keys_safe(map, key);
        });
    return options;
}

c::PlanningBorrow<const c::Project> project(Names names, Plan child, c::AliasProjectionOptions options = {}) { return make<c::Project>(std::move(names), child, options); }
auto run(d::DuckDB &database) {
    auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto &connection = *lease.get();
    auto a = make<c::AttributeReference>("a", d::LogicalType::INTEGER);
    auto b = make<c::AttributeReference>("b", d::LogicalType::INTEGER);
    auto source = make<c::LocalRelation>(c::LogicalPlan::Attributes{a, b});
    lemo::CatalystExpressionCompiler compiler(connection, c::AttributeSeq({a, b}));
    auto options = services(lease, {a, b}); auto executor = make<Executor>(options); auto rule = make<c::CollapseProject>(options);
    auto alias = make<c::Alias>(cost(a), "x"); auto x = alias->to_attribute();
    auto lower = project({alias, b}, source, c::AliasProjectionOptions{7, true});
    auto upper = project({make<c::Alias>(cost(x), "y"), b}, lower);
    auto collapsed = cast<const c::Project>(executor->execute(upper));
    check(collapsed && collapsed->child() == source && collapsed->missing_input().empty() && collapsed->same_output(*upper), "dependent deterministic projects collapse with stable output and input scope");
    check(collapsed->projection_options().candidate_limit == 7 && !collapsed->projection_options().empty_to_null_ordering_compatible, "lower source options retained and changed-expression backend proof invalidated");
    check(make<Executor>(options, false)->execute(upper) == upper && rule->apply(collapsed) == collapsed, "optional exclusion and idempotence");
    check(!rule->can_collapse_expressions({x, x}, Names{alias}, false), "all duplicate references are counted, not an AttributeSet");
    check(rule->can_collapse_expressions({x, x}, Names{alias}, true), "alwaysInline overrides cost but not determinism");
    auto alternate = x->with_nullability(!x->nullable());
    check(rule->can_collapse_expressions({x, alternate}, Names{alias}, false), "same ExprId but structurally distinct Attributes retain source groupBy(identity) semantics");
    auto volatile_alias = make<c::Alias>(make<Volatile>(a), "v");
    auto v = volatile_alias->to_attribute();
    check(!rule->can_collapse_expressions({v}, Names{volatile_alias}, true), "nondeterminism is a gate even for single-use and forced inline");
    auto unused_volatile = project({volatile_alias, a}, source);
    auto independent = project({make<c::Alias>(cost(a), "out")}, unused_volatile);
    check(cast<const c::Project>(rule->apply(independent))->child() == source, "unreferenced nondeterministic producer does not block source-independent collapse");
    auto duplicated = project({make<c::Alias>(make<c::CreateArray>(c::Expression::Children{x, x}), "twice")}, lower);
    check(rule->apply(duplicated) == duplicated && cast<const c::Project>(rule->apply(project(duplicated->project_list().to_vector(), lower), true))->child() == source, "source rule rejects repeated noncheap producer and supports explicit override");
    auto bad = compiler.bind_cast(make<c::Cast>(make<c::Literal>(d::Value("bad")), d::LogicalType::INTEGER));
    check(bad->foldable() && bad->deterministic() && bad->throwable(), "native bad CAST isolates error qualification from cost");
    auto bad_alias = make<c::Alias>(bad, "bad");
    auto bad_ref = bad_alias->to_attribute();
    auto bad_lower = project({bad_alias}, source);
    for (bool force : {false, true}) {
        auto conditional = make<c::If>(c::Literal::false_literal(), bad_ref, number(7));
        auto guarded = project({make<c::Alias>(conditional, "guarded")}, bad_lower);
        check(rule->apply(guarded, force) == guarded, "throwable producer cannot move into an unselected conditional even with alwaysInline");
        auto case_when = make<c::CaseWhen>(c::CaseWhen::Branches{{c::Literal::false_literal(), bad_ref}}, number(7));
        auto guarded_case = project({make<c::Alias>(case_when, "guarded_case")}, bad_lower);
        check(rule->apply(guarded_case, force) == guarded_case,
            "throwable producer cannot move into unselected CASE branch even with alwaysInline");
        check(!rule->can_collapse_expressions({bad_ref, bad_ref}, Names{bad_alias}, force),
            "cheap foldable throwing producer cannot be duplicated even with alwaysInline");
    }
    auto metadata = c::MetadataBuilder().put("keep", true).build();
    auto annotated_alias = make<c::Alias>(a, "original", c::ExprId::new_expr_id(), std::vector<std::string>{}, metadata);
    auto metadata_lower = project({annotated_alias}, source);
    auto renamed_attribute = metadata_lower->output()[0]->with_name("UPPER");
    auto renamed = cast<const c::Project>(rule->apply(project({renamed_attribute}, metadata_lower)));
    check(renamed->output()[0]->name() == "UPPER" && renamed->output()[0]->metadata().contains("keep"), "source top-level Attribute rename and metadata survive alias replacement");
    auto aggregate = make<c::Aggregate>(c::Expression::Children{a, b}, Names{alias, b}, source);
    auto aggregate_upper = project({make<c::Alias>(cost(x), "y"), b}, aggregate);
    auto aggregate_collapsed = cast<const c::Aggregate>(rule->apply(aggregate_upper));
    check(aggregate_collapsed && aggregate_collapsed->grouping_expressions() == aggregate->grouping_expressions() &&
        aggregate_collapsed->hint() == aggregate->hint() && aggregate_collapsed->same_output(*aggregate_upper), "project collapses into Aggregate and preserves group/hint/output contracts");
    auto correlated = make<c::ScalarSubquery>(project({make<c::Alias>(number(1), "one")}, make<c::OneRowRelation>()), c::Expression::Children{a});
    auto correlated_upper = project({make<c::Alias>(correlated, "s")}, aggregate);
    check(rule->apply(correlated_upper) == correlated_upper, "correlated subquery remains outside Aggregate");
    // Four exact source renaming shapes. Wrappers remain in the same order.
    auto renaming_lower = project({make<c::Alias>(a, "x")}, source);
    auto output = renaming_lower->output()[0];
    std::vector<Plan> wrappers{
        make<c::LocalLimit>(number(1), renaming_lower),
        make<c::GlobalLimit>(number(1), make<c::LocalLimit>(number(1), renaming_lower)),
        make<c::Repartition>(3, true, renaming_lower),
        make<c::Sample>(0.0, 0.6, false, 11, renaming_lower)};
    for (const auto &wrapper : wrappers) {
        auto before = project({make<c::Alias>(output, "renamed")}, wrapper);
        auto after = rule->apply(before); auto walk = after;
        check(after->node_name() == wrapper->node_name() && after->output()[0]->name() == "renamed", "source wrapper root remains while outer rename project disappears");
        while (!cast<const c::Project>(walk)) walk = walk->children()[0];
        check(cast<const c::Project>(walk)->child() == source, "renaming reaches original lower project only");
        auto computation = project({make<c::Alias>(cost(output), "computed")}, wrapper);
        check(rule->apply(computation) == computation, "non-renaming expression does not cross source wrapper");
    }
    // Real nested simplification decides collection costs; no mocked cheapness callback.
    auto named = compiler.bind_named_struct(make<c::CreateNamedStruct>(c::Expression::Children{
        make<c::Literal>(d::Value("cheap")), a,
        make<c::Literal>(d::Value("expensive")), cost(a),
        make<c::Literal>(d::Value("other")), cost(b)}));
    auto collection = make<c::Alias>(named, "struct"); auto s = collection->to_attribute();
    auto cheap = make<c::GetStructField>(s, 0), expensive = make<c::GetStructField>(s, 1), other = make<c::GetStructField>(s, 2);
    check(rule->can_collapse_expressions({cheap, expensive}, Names{collection}, false), "one noncheap extraction is permitted after actual simplification");
    check(!rule->can_collapse_expressions({expensive, expensive}, Names{collection}, false), "second noncheap extraction of same field is rejected");
    check(!rule->can_collapse_expressions({expensive, other}, Names{collection}, false), "source distinct-expensive-access TODO remains conservative");
    check(rule->can_collapse_expressions({s, cheap}, Names{collection}, false) &&
        !rule->can_collapse_expressions({s, expensive}, Names{collection}, false), "direct collection access shares noncheap visitor state across consumers");
    check(c::CollapseProject::is_cheap(a) && c::CollapseProject::is_cheap(number(1)) && !c::CollapseProject::is_cheap(cost(a)), "source cheapness does not classify generic nonfoldable native functions as NativeScalarUDF");
    // Genuine DuckDB two-step and collapsed projection execution.
    d::DataChunk input; input.Initialize(d::Allocator::DefaultAllocator(), {d::LogicalType::INTEGER, d::LogicalType::INTEGER}); input.SetChildCardinality(3);
    input.data[0].SetValue(0, d::Value::INTEGER(10)); input.data[0].SetValue(1, d::Value(d::LogicalType::INTEGER)); input.data[0].SetValue(2, d::Value::INTEGER(30));
    for (d::idx_t i = 0; i < 3; ++i) input.data[1].SetValue(i, d::Value::INTEGER(static_cast<int>(i)));
    auto evaluate = [&](const c::Project &p, const c::LogicalPlan::Attributes &attrs, d::DataChunk &rows) {
        lemo::CatalystExpressionCompiler local(connection, c::AttributeSeq(attrs));
        d::vector<d::unique_ptr<d::Expression>> native; d::vector<d::LogicalType> types;
        for (const auto &e : p.project_list()) { native.push_back(local.compile(e)); types.push_back(e->data_type()); }
        auto output_chunk = d::make_uniq<d::DataChunk>(); output_chunk->Initialize(d::Allocator::DefaultAllocator(), types);
        connection.context->RunFunctionInTransaction([&] { d::ExpressionExecutor executor(*connection.context, native); executor.Execute(rows, *output_chunk); });
        return output_chunk;
    };
    bool original_error = false;
    try { evaluate(*bad_lower, source->output(), input); }
    catch (const d::Exception &error) {
        original_error = std::string(error.what()).find("Could not convert") != std::string::npos;
    }
    check(original_error, "original eager lower projection must retain native conversion error");
    auto unsafe_inline = project({make<c::Alias>(make<c::If>(c::Literal::false_literal(), bad, number(7)), "out")}, source);
    auto skipped_error = evaluate(*unsafe_inline, source->output(), input);
    check(skipped_error->size() == input.size() && skipped_error->GetValue(0, 0) == d::Value::INTEGER(7),
        "independent native witness shows why moving bad producer under false If is unsafe");
    for(d::idx_t i=0;i<input.size();++i)
        check(skipped_error->GetValue(0,i)==d::Value::INTEGER(7),"inactive bad producer changed a later witness row");
    auto intermediate = evaluate(*lower, source->output(), input), before = evaluate(*upper, lower->output(), *intermediate), after = evaluate(*collapsed, source->output(), input);
    check(before->size() == 3 && after->size() == 3, "native projection cardinality retained");
    const std::vector<std::vector<d::Value>> expected{
        {d::Value::INTEGER(10),d::Value::INTEGER(0)},
        {d::Value::INTEGER(1),d::Value::INTEGER(1)},
        {d::Value::INTEGER(30),d::Value::INTEGER(2)}};
    for (d::idx_t i = 0; i < 3; ++i) for (d::idx_t column = 0; column < 2; ++column)
        check(d::Value::NotDistinctFrom(before->GetValue(column,i),expected[i][column]) &&
              d::Value::NotDistinctFrom(after->GetValue(column,i),expected[i][column]),
              "native projection differs from fixed coalesce values/order after collapse");
    return executor;
}
}
int main() {
    try {
        lemo::test::initialize_planner_conf();
        d::DuckDB database(nullptr);
        lemo::execution::PlanningHeapHost host;
        auto root = host.export_root([&](c::PlanningOwnerAccess &) { python_cost_contracts(); auto executor = run(database); return executor; });
        host.collect();
        host.invoke([&](c::PlanningOwnerAccess &access) {
            auto plan = project({make<c::Alias>(number(1), "retained")}, make<c::OneRowRelation>());
            check(access.borrow(root)->execute(plan) == plan, "Root retains actual executor and native services across frames");
        });
        std::cout << "CollapseProject source cost/reference/renaming and native projections passed\n";
    } catch (const std::exception &e) { std::cerr << e.what() << '\n'; return 1; }
}
