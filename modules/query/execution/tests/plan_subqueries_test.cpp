#include "gtest_runner.hpp"
#include "lemo/execution/plan_subqueries.hpp"
#include "lemo/execution/adaptive/plan_adaptive_subqueries.hpp"
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/in_subquery_exec.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/spark_planner.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/subquery_adaptive_broadcast_exec.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning_subquery.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/plans/logical/return_answer.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/cli/native_scalar_subquery_runtime.hpp"
#include "lemo/cli/native_in_subquery_runtime.hpp"
#include "managed_physical_fixture.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include <iostream>

// Complete subquery.scala preparation branches against real permanent trees,
// ordinary QueryExecution preparations and DuckDB-backed completed data. The
// fixture planner/collection backend is explicit: this does not certify native
// scheduling, broadcast transport or public PG subquery support.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace d = duckdb;
using lemo::test::physical::make;
using lemo::test::physical::cast;
using LP = c::LogicalPlan::Ptr;
using PP = e::SparkPlan::Ptr;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F function, const std::string &message) {
    try { function(); }
    catch (const std::exception &error) {
        check(std::string(error.what()).find(message) != std::string::npos, "unexpected subquery planning failure");
        return;
    }
    throw std::runtime_error("expected subquery planning failure: " + message);
}
class Strategy final : public e::SparkStrategy {
    struct GCArgs { bool fails; };
    friend struct c::NodeFactory<Strategy>;
    static GCArgs prepare(e::PlanningOwnerAccess &, bool fails) { return {fails}; }
public:
    Strategy(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkStrategy(access), fails_(args.fails) {}
    Candidates apply(const LP &input) const override {
        if (fails_) throw std::runtime_error("original subquery planner failure");
        if (auto answer = cast<c::ReturnAnswer>(input)) return apply(answer->child());
        if (auto project = cast<c::Project>(input)) {
            const auto list = project->project_list();
            return {make<e::ProjectExec>(e::ProjectExec::NamedList(list.begin(), list.end()), plan_later(project->child()))};
        }
        if (cast<c::LocalRelation>(input)) return {make<e::EmptyRelationExec>(input)};
        return {};
    }
private:
    const bool fails_;
};
class Planner final : public e::SparkPlanner {
    struct GCArgs { cppgc::Member<const Strategy> strategy; };
    friend struct c::NodeFactory<Planner>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, bool fails) { return {access.member(make<Strategy>(fails))}; }
public:
    Planner(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlanner(access), strategy_(args.strategy) {}
    std::vector<StrategyPtr> strategies() const override { return {e::CurrentAccess::get().local(strategy_)}; }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlanner::Trace(visitor); visitor->Trace(strategy_); }
private:
    cppgc::Member<const Strategy> strategy_;
};
class Backend final : public e::SparkPlanRDDBackend {
    struct GCArgs { cppgc::Member<const e::CollectedSubqueryResult> rows; };
    friend struct c::NodeFactory<Backend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::CollectedSubqueryResult::Ptr rows) { return {access.member(rows)}; }
public:
    Backend(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlanRDDBackend(access), rows_(args.rows) {}
    void prepare_subquery(e::PlanningBorrow<const e::CollectedSubqueryExec>) const override {}
    e::CollectedSubqueryResult::Ptr collect_subquery_ready(e::PlanningBorrow<const e::CollectedSubqueryExec>) const override {
        return c::CurrentAccess::get().local(rows_);
    }
    BatchRDDPtr data_source(e::PlanningBorrow<const e::datasources::v2::BatchScanExec>) const override { throw std::logic_error("fixture collection is already complete"); }
    BatchRDDPtr project(e::PlanningBorrow<const e::ProjectExec>, BatchRDDPtr) const override { throw std::logic_error("fixture collection is already complete"); }
    BatchRDDPtr filter(e::PlanningBorrow<const e::FilterExec>, BatchRDDPtr) const override { throw std::logic_error("fixture collection is already complete"); }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlanRDDBackend::Trace(visitor); visitor->Trace(rows_); }
private:
    cppgc::Member<const e::CollectedSubqueryResult> rows_;
};
e::CollectedSubqueryResult::Ptr collect(const lemo::NativePlanningConnection &connection, const std::string &sql) {
    auto result = connection.get()->Query(sql);
    check(!result->HasError(), "native completed subquery fixture failed");
    std::vector<d::unique_ptr<d::DataChunk>> owned;
    std::vector<std::reference_wrapper<d::DataChunk>> batches;
    while (auto batch = result->Fetch()) owned.push_back(std::move(batch));
    for (auto &batch : owned) batches.emplace_back(*batch);
    return lemo::collected_native_subquery_result(std::make_shared<lemo::NativeLocalRelationData>(connection, result->GetTypes(), batches));
}
class Session final : public e::QueryExecutionSession {
    using Fields = std::tuple<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const Planner>,
        cppgc::Member<const e::ScalarSubqueryRuntime>, cppgc::Member<const e::InSubqueryRuntime>, cppgc::Member<const Backend>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Session>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, lemo::NativePlanningConnection connection,
            e::CollectedSubqueryResult::Ptr rows, bool runtimes = true, bool fail_planner = false) {
        auto conf = c::NativeSQLConfLease::create();
        conf.get()->set_conf_string("spark.sql.adaptive.enabled", "false");
        e::ScalarSubqueryRuntime::Ptr scalar;
        e::InSubqueryRuntime::Ptr in;
        if (runtimes) {
            scalar = make<lemo::NativeScalarSubqueryRuntime>();
            in = make<lemo::NativeInSubqueryRuntime>(connection);
        }
        return {{c::qualify_native(conf), access.member(make<Planner>(fail_planner)),
            access.member(scalar), access.member(in),
            access.member(make<Backend>(rows))}};
    }
public:
    Session(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args.fields)) {}
    struct Scope final : ActiveScope {
        explicit Scope(e::PlanningBorrow<const Session> session)
            : session_(session), conf_(session->fields_.get<0>().get().get()) { ++session_->active; }
        ~Scope() override { --session_->active; }
        e::PlanningBorrow<const Session> session_;
        lemo::sql::internal::SQLConf::ExistingScope conf_;
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(local_self<Session>()); }
    e::PlanningBorrow<const c::Analyzer> analyzer() const override { throw std::logic_error("prepared logical subquery must not be analyzed again"); }
    e::PlanningBorrow<const c::Optimizer> optimizer() const override { throw std::logic_error("prepared logical subquery must not be globally optimized again"); }
    e::PlanningBorrow<const e::SparkPlanner> planner() const override {
        check(active > 0, "subquery planner requires the actual active Session");
        return c::CurrentAccess::get().local(fields_.get<1>());
    }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return fields_.get<0>().get().get(); }
    e::PlanningBorrow<const e::ScalarSubqueryRuntime> scalar_subquery_runtime() const override { return c::CurrentAccess::get().local(fields_.get<2>()); }
    e::PlanningBorrow<const e::InSubqueryRuntime> in_subquery_runtime() const override { return c::CurrentAccess::get().local(fields_.get<3>()); }
    e::PlanningBorrow<const e::SparkPlanRDDBackend> native_rdd_backend() const override { return c::CurrentAccess::get().local(fields_.get<4>()); }
    LogicalRules plan_normalization_rules() const override { return {}; }
    LogicalPtr use_cached_data(LogicalPtr plan) const override { return plan; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override {}
    void analysis_error(e::PlanningBorrow<const e::QueryExecution>, c::PlanningFailure::Ptr) const override { throw std::logic_error("unexpected analysis callback"); }
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
    mutable int active = 0;
private:
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const Planner>,
        cppgc::Member<const e::ScalarSubqueryRuntime>, cppgc::Member<const e::InSubqueryRuntime>, cppgc::Member<const Backend>> fields_;
};
e::PlanningBorrow<const c::LocalRelation> logical(const d::vector<d::LogicalType> &types) {
    c::LogicalPlan::Attributes attrs;
    for (size_t i = 0; i < types.size(); ++i) attrs.push_back(make<c::AttributeReference>("c" + std::to_string(i), types[i]));
    return make<c::LocalRelation>(attrs);
}
PP physical_with(c::Expression::Ptr expression) {
    auto input = make<e::EmptyRelationExec>(logical({d::LogicalType::INTEGER}));
    return make<e::ProjectExec>(e::ProjectExec::NamedList{make<c::Alias>(expression, "value")}, input);
}
c::Expression::Ptr projected(PP plan) {
    const auto project = cast<e::ProjectExec>(plan);
    check(bool(project), "fixture expression remains projected");
    const auto alias = cast<c::Alias>(project->project_list().at(0));
    check(bool(alias), "projection preserves named identity");
    return alias->child();
}
void preparation_contract() {
    d::DuckDB database(nullptr);
    const auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    const auto rows = collect(connection, "SELECT 42::INTEGER value");
    const auto session = make<Session>(connection, rows);
    const auto rule = make<e::PlanSubqueries>(session);
    const auto plain = physical_with(make<c::Literal>(d::Value::INTEGER(3)));
    check(rule->apply(plain) == plain, "pattern pruning preserves plans without logical subqueries");
    const auto query = logical(rows->types());
    const auto scalar = make<c::ScalarSubquery>(query, c::Expression::Children{}, c::ExprId(701));
    const auto prepared = rule->apply(physical_with(scalar));
    const auto executable = cast<e::ScalarSubquery>(projected(prepared));
    check(executable && executable->expr_id() == scalar->expr_id() && executable->plan()->name() == "scalar-subquery#701",
        "logical scalar becomes physical scalar with exact ExprId and source name");
    const auto collection = cast<e::SubqueryExec>(executable->plan());
    check(collection && collection->max_num_rows() == 2 && !executable->updated(), "source scalar collection retains the two-row cardinality witness");
    executable->update_result();
    check(executable->to_literal()->value().GetValue<int32_t>() == 42, "planned scalar uses actual ready native collection and value provider");
    check(session->active == 0 && rule->apply(prepared) == prepared, "Session scope is released and physical subqueries are not planned twice");
    auto wrapper = rule->apply(physical_with(make<c::IsNotNull>(scalar)));
    check(bool(cast<e::ScalarSubquery>(projected(wrapper)->children()[0])),
        "scalar preparation descends through ordinary expression children");
    auto nested_logical = make<c::Project>(c::Project::ProjectList{make<c::Alias>(scalar, "nested")}, query);
    auto nested = cast<e::ScalarSubquery>(projected(rule->apply(physical_with(make<c::ScalarSubquery>(nested_logical)))));
    check(nested && cast<e::ScalarSubquery>(projected(nested->plan()->child())),
        "prepareExecutedPlan recursively applies the same ordinary subquery preparation to nested logical plans");
    auto list = make<c::ListQuery>(query, c::Expression::Children{}, c::ExprId(702), 1);
    auto probe = make<c::Literal>(d::Value::INTEGER(42));
    auto in = make<c::InSubquery>(c::Expression::Children{probe}, list);
    auto physical_in = cast<e::InSubqueryExec>(projected(rule->apply(physical_with(in))));
    check(physical_in && physical_in->child() == probe && physical_in->expr_id() == list->expr_id() &&
        !physical_in->is_dynamic_pruning() && physical_in->plan()->name() == "subquery#702" &&
        !cast<e::SubqueryExec>(physical_in->plan())->max_num_rows(), "single-value IN keeps the original probe and uses unbounded non-DPP source collection");
    rejects([&] { physical_in->update_result(); }, "actual subquery broadcast publisher unavailable");
    check(physical_in->values() == rows, "source result assignment precedes broadcast failure; no local fake broadcast is installed");
    auto two_rows = collect(connection, "SELECT 42::INTEGER a,'x'::VARCHAR b");
    auto two_session = make<Session>(connection, two_rows);
    auto two_list = make<c::ListQuery>(logical(two_rows->types()), c::Expression::Children{}, c::ExprId(703), 2);
    auto values = c::Expression::Children{probe, make<c::Literal>(d::Value("x"))};
    auto two_in = make<c::InSubquery>(values, two_list);
    auto multi = cast<e::InSubqueryExec>(projected(make<e::PlanSubqueries>(two_session)->apply(physical_with(two_in))));
    auto row = cast<c::CreateNamedStruct>(multi->child());
    check(row && row->binding_matches_input() && row->names() == std::vector<std::optional<std::string>>{"col_0", "col_1"} &&
        row->val_exprs()[0] == values[0] && row->val_exprs()[1] == values[1], "multi-value IN constructs and binds exact col_i named-row inputs");
    rejects([&] { multi->update_result(); }, "actual subquery broadcast publisher unavailable");
    lemo::CatalystExpressionCompiler compiler(*connection.get(), c::AttributeSeq(std::vector<c::AttributePtr>{}));
    check(compiler.evaluate_constant(multi->prepared_in_set()).GetValue<bool>(), "actual native row membership consumes the prepared multi-column result after its explicit publication failure");
    const auto missing = make<e::PlanSubqueries>(make<Session>(connection, two_rows, false));
    rejects([&] { missing->apply(physical_with(two_in)); }, "native IN subquery row binding unavailable");
    rejects([&] { make<e::PlanSubqueries>(make<Session>(connection, rows, true, true))->apply(physical_with(scalar)); },
        "original subquery planner failure");
    check(session->active == 0, "planning failures release the active Session");
}
void adaptive_preparation_contract() {
    namespace aq = e::adaptive;
    d::DuckDB database(nullptr);
    const auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    const auto rows = collect(connection, "SELECT 42::INTEGER value");
    // Any attempt to recompile a map entry through this Session fails.
    const auto session = make<Session>(connection, rows, true, true);
    const auto query = logical(rows->types());
    const auto first = make<e::EmptyRelationExec>(query);
    const auto second = make<e::EmptyRelationExec>(logical(rows->types()));
    const auto third = make<e::EmptyRelationExec>(logical(rows->types()));
    const auto rule = make<aq::PlanAdaptiveSubqueries>(aq::PlanAdaptiveSubqueries::SubqueryMap{
        {801, first}, {802, second}, {803, third}}, session);
    const auto scalar = make<c::ScalarSubquery>(query, c::Expression::Children{}, c::ExprId(801));
    const auto lowered = cast<e::ScalarSubquery>(projected(rule->apply(physical_with(scalar))));
    check(lowered && lowered->expr_id() == scalar->expr_id() && lowered->plan()->child() == first &&
        lowered->plan()->name() == "subquery#801" && cast<e::SubqueryExec>(lowered->plan())->max_num_rows() == 2,
        "adaptive scalar uses its exact compiled map entry, shared ExprId and two-row collection bound without planning again");
    auto repeated = cast<e::ScalarSubquery>(projected(rule->apply(physical_with(scalar))));
    check(repeated->plan()->child() == first && lowered->plan()->child() == repeated->plan()->child(),
        "repeated adaptive ExprId references reuse the same compiled physical plan");
    auto distinct = cast<e::ScalarSubquery>(projected(rule->apply(physical_with(
        make<c::ScalarSubquery>(query, c::Expression::Children{}, c::ExprId(802))))));
    check(distinct->plan()->child() == second && distinct->plan()->child() != first,
        "same logical shape and column names with different ExprIds select different exact map entries");
    auto probe = make<c::Literal>(d::Value::INTEGER(42));
    auto list = make<c::ListQuery>(query, c::Expression::Children{}, c::ExprId(802), 1);
    auto in = make<c::InSubquery>(c::Expression::Children{probe}, list);
    auto physical_in = cast<e::InSubqueryExec>(projected(rule->apply(physical_with(in))));
    check(physical_in && physical_in->child() == probe && physical_in->expr_id() == list->expr_id() &&
        physical_in->plan()->child() == second && !physical_in->is_dynamic_pruning(),
        "adaptive IN retains probe and ExprId and uses its original non-DPP compiled child");
    rejects([&] { physical_in->update_result(); }, "actual subquery broadcast publisher unavailable");
    for (const bool only_broadcast : {false, true}) {
        auto pruning = make<c::DynamicPruningSubquery>(probe, query,
            c::Expression::Children{query->output()[0]}, std::vector<int32_t>{0}, only_broadcast, c::ExprId(803));
        auto predicate = cast<c::DynamicPruningExpression>(projected(rule->apply(physical_with(pruning))));
        auto dynamic_in = predicate ? cast<e::InSubqueryExec>(predicate->child()) : e::PlanningBorrow<const e::InSubqueryExec>{};
        auto broadcast = dynamic_in ? cast<e::SubqueryAdaptiveBroadcastExec>(dynamic_in->plan()) :
            e::PlanningBorrow<const e::SubqueryAdaptiveBroadcastExec>{};
        check(predicate && dynamic_in && broadcast && dynamic_in->is_dynamic_pruning() &&
            dynamic_in->expr_id() == pruning->expr_id() && dynamic_in->child() == probe && broadcast->child() == third &&
            broadcast->name() == "dynamicpruning#803" && broadcast->indices() == std::vector<int32_t>{0} &&
            broadcast->only_in_broadcast() == only_broadcast && broadcast->build_plan() == query &&
            broadcast->build_keys() == c::Expression::Children{query->output()[0]},
            "adaptive DPP builds the exact source broadcast placeholder inside a dynamic IN predicate");
        rejects([&] { broadcast->execute(); }, "SubqueryAdaptiveBroadcastExec");
    }
    const auto absent = make<c::ScalarSubquery>(query, c::Expression::Children{}, c::ExprId(999));
    rejects([&] { rule->apply(physical_with(absent)); }, "ExprId is absent");
    rejects([&] { make<aq::PlanAdaptiveSubqueries>(aq::PlanAdaptiveSubqueries::SubqueryMap{{1, PP{}}}, session); }, "null plan");
    check(session->active == 0, "adaptive map preparation and missing-key failure release the Session");
    const auto plain = physical_with(probe);
    check(rule->apply(plain) == plain, "adaptive rule leaves expressions without logical subquery patterns unchanged");
    // Multi-column row binding is the same source constructor as ordinary IN.
    auto two_query = logical({d::LogicalType::INTEGER, d::LogicalType::VARCHAR});
    auto two_physical = make<e::EmptyRelationExec>(two_query);
    auto two_list = make<c::ListQuery>(two_query, c::Expression::Children{}, c::ExprId(804), 2);
    auto two_in = make<c::InSubquery>(c::Expression::Children{probe, make<c::Literal>(d::Value("x"))}, two_list);
    auto two_rule = make<aq::PlanAdaptiveSubqueries>(aq::PlanAdaptiveSubqueries::SubqueryMap{{804, two_physical}}, session);
    auto multi = cast<e::InSubqueryExec>(projected(two_rule->apply(physical_with(two_in))));
    auto row = multi ? cast<c::CreateNamedStruct>(multi->child()) : e::PlanningBorrow<const c::CreateNamedStruct>{};
    check(row && row->binding_matches_input() && row->names() == std::vector<std::optional<std::string>>{"col_0", "col_1"} &&
        multi->plan()->child() == two_physical, "adaptive multi-column IN binds its col_i tuple without recompiling the physical map");
}
void rule_lifetime() {
    d::DuckDB database(nullptr);
    e::PlanningHeapHost host;
    e::PlanningRoot<const e::PlanSubqueries> root;
    std::weak_ptr<d::Connection> connection;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        connection = lease.get();
        root = access.export_root(make<e::PlanSubqueries>(make<Session>(lease, collect(lease, "SELECT 7::INTEGER value"))));
    });
    host.collect(); check(!connection.expired(), "PlanSubqueries keeps the actual Session/runtime/native collection graph alive across frames");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto plan = access.borrow(root)->apply(physical_with(make<c::ScalarSubquery>(logical({d::LogicalType::INTEGER}))));
        auto scalar = cast<e::ScalarSubquery>(projected(plan));
        scalar->update_result();
        check(scalar->to_literal()->value().GetValue<int32_t>() == 7, "retained rule executes its original Session preparation after GC");
    });
    root.reset(); host.collect(); check(connection.expired(), "last rule root releases Session and completed native result"); host.close();
}
void adaptive_rule_lifetime() {
    namespace aq = e::adaptive;
    d::DuckDB database(nullptr);
    e::PlanningHeapHost host;
    e::PlanningRoot<const aq::PlanAdaptiveSubqueries> root;
    std::weak_ptr<d::Connection> connection;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        connection = lease.get();
        auto compiled = make<e::EmptyRelationExec>(logical({d::LogicalType::INTEGER}));
        auto rule = make<aq::PlanAdaptiveSubqueries>(aq::PlanAdaptiveSubqueries::SubqueryMap{{811, compiled}},
            make<Session>(lease, collect(lease, "SELECT 17::INTEGER value"), true, true));
        root = access.export_root(rule);
    });
    host.collect(); check(!connection.expired(), "adaptive map rule retains Session/runtime and exact compiled plan Members across GC");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto rule = access.borrow(root);
        const auto mapped = rule->subquery_map().at(811);
        auto expression = make<c::ScalarSubquery>(logical({d::LogicalType::INTEGER}), c::Expression::Children{}, c::ExprId(811));
        auto scalar = cast<e::ScalarSubquery>(projected(rule->apply(physical_with(expression))));
        check(scalar->plan()->child() == mapped, "adaptive map preserves exact compiled plan identity after frame exit and GC");
        scalar->update_result();
        check(scalar->to_literal()->value().GetValue<int32_t>() == 17, "adaptive mapped scalar consumes actual ready native result after GC");
    });
    root.reset(); host.collect(); check(connection.expired(), "last adaptive rule root releases compiled map and native backing"); host.close();
}
} // namespace

TEST(SparkPlanSubqueries, PreparationContract) {
    lemo::test::physical::owner_run([] {
        preparation_contract();
    });
}

TEST(SparkPlanSubqueries, AdaptivePreparationContract) {
    lemo::test::physical::owner_run([] {
        adaptive_preparation_contract();
    });
}

TEST(SparkPlanSubqueries, RuleLifetime) {
    rule_lifetime();
}

TEST(SparkPlanSubqueries, AdaptiveRuleLifetime) {
    adaptive_rule_lifetime();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
