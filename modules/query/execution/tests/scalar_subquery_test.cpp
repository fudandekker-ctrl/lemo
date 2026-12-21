#include "gtest_runner.hpp"
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/subquery_exec.hpp"
#include "lemo/execution/reused_subquery_exec.hpp"
#include "lemo/execution/spark_plan_rdd_backend.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/cli/native_scalar_subquery_runtime.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/analysis/planning_failure.hpp"
#include "managed_physical_fixture.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include <iostream>

// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// subquery.scala:57-100; SubquerySuite simple scalar, empty result and
// SCALAR_SUBQUERY_TOO_MANY_ROWS. Data is computed by actual DuckDB. The
// explicit completed-result backend does not claim production scheduling.
namespace {
namespace c = lemo::catalyst;
namespace e = lemo::execution;
namespace d = duckdb;
using lemo::test::physical::make;
using lemo::test::physical::cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F function, const std::string &message) {
    try { function(); }
    catch (const std::exception &error) {
        check(std::string(error.what()).find(message) != std::string::npos, "unexpected scalar rejection");
        return;
    }
    throw std::runtime_error("expected scalar rejection: " + message);
}
class CollectionBackend final : public e::SparkPlanRDDBackend {
    struct GCArgs { cppgc::Member<const e::CollectedSubqueryResult> result; bool fails; };
    friend struct c::NodeFactory<CollectionBackend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::CollectedSubqueryResult::Ptr result, bool fails = false) {
        return {access.member(result), fails};
    }
public:
    CollectionBackend(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SparkPlanRDDBackend(access), result_(args.result), failures_(args.fails ? 1 : 0) {}
    void Trace(cppgc::Visitor *visitor) const override { SparkPlanRDDBackend::Trace(visitor); visitor->Trace(result_); }
    void prepare_subquery(e::PlanningBorrow<const e::CollectedSubqueryExec>) const override { ++prepares; }
    e::CollectedSubqueryResult::Ptr collect_subquery_ready(e::PlanningBorrow<const e::CollectedSubqueryExec>) const override {
        if (failures_ > 0) { --failures_; throw std::runtime_error("original scalar collection error"); }
        return c::CurrentAccess::get().local(result_);
    }
    BatchRDDPtr data_source(e::PlanningBorrow<const e::datasources::v2::BatchScanExec>) const override { throw std::logic_error("unused scan"); }
    BatchRDDPtr project(e::PlanningBorrow<const e::ProjectExec>, BatchRDDPtr) const override { throw std::logic_error("unused project"); }
    BatchRDDPtr filter(e::PlanningBorrow<const e::FilterExec>, BatchRDDPtr) const override { throw std::logic_error("unused filter"); }
    mutable int prepares = 0;
private:
    cppgc::Member<const e::CollectedSubqueryResult> result_;
    mutable int failures_;
};
e::CollectedSubqueryResult::Ptr collect(const lemo::NativePlanningConnection &lease, const std::string &sql) {
    auto result = lease.get()->Query(sql);
    check(!result->HasError(), "DuckDB scalar fixture query failed");
    std::vector<d::unique_ptr<d::DataChunk>> owned;
    std::vector<std::reference_wrapper<d::DataChunk>> chunks;
    while (auto batch = result->Fetch()) owned.push_back(std::move(batch));
    for (auto &batch : owned) chunks.emplace_back(*batch);
    return lemo::collected_native_subquery_result(std::make_shared<lemo::NativeLocalRelationData>(lease, result->GetTypes(), chunks));
}
e::PlanningBorrow<const e::SubqueryExec> source(e::CollectedSubqueryResult::Ptr rows,
        e::PlanningBorrow<const CollectionBackend> backend = {}, bool nullable = true) {
    c::LogicalPlan::Attributes attrs;
    for (size_t i = 0; i < rows->types().size(); ++i)
        attrs.push_back(make<c::AttributeReference>("value_" + std::to_string(i), rows->types()[i], nullable));
    auto logical = make<c::LocalRelation>(attrs);
    auto physical = make<e::EmptyRelationExec>(logical);
    auto access = c::CurrentAccess::get();
    auto result = e::SubqueryExec::create_for_scalar_subquery(access, "scalar-source", physical);
    result->bind_rdd_backend(backend ? backend : make<CollectionBackend>(rows));
    return result;
}
void scalar_contract() {
    d::DuckDB database(nullptr);
    auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto runtime = make<lemo::NativeScalarSubqueryRuntime>();
    lemo::CatalystExpressionCompiler compiler(*lease.get(), c::AttributeSeq(std::vector<c::AttributePtr>{}));
    auto one = collect(lease, "SELECT 42::INTEGER value");
    auto subquery = source(one, {}, false);
    auto node = make<e::ScalarSubquery>(subquery, c::ExprId(901), runtime);
    check(subquery->max_num_rows() == 2 && !subquery->output()[0]->nullable() &&
        node->nullable() && !node->foldable() && !node->updated() && node->children().empty(), "scalar initial state, two-row bound and nullable leaf contract");
    check(node->data_type() == d::LogicalType::INTEGER &&
        node->tree_pattern_bits().contains_pattern(c::TreePattern::PLAN_EXPRESSION) &&
        !node->tree_pattern_bits().contains_pattern(c::TreePattern::SCALAR_SUBQUERY), "physical scalar has the source plan-expression pattern, not a remaining logical scalar");
    check(e::ExecSubqueryExpression::has_subquery(node) &&
        !e::ExecSubqueryExpression::has_subquery(make<c::Literal>(d::Value::INTEGER(1))),
        "ExecSubqueryExpression extractor recognizes the physical scalar role");
    rejects([&] { node->to_literal(); }, "has not finished");
    const auto hash = node->hash_code();
    node->update_result();
    check(node->updated() && node->hash_code() == hash &&
        compiler.evaluate_constant(node->to_literal()).GetValue<int32_t>() == 42, "actual native value becomes a prepared native literal");
    auto fresh = make<e::ScalarSubquery>(subquery, c::ExprId(901), runtime);
    check(node->fast_equals(*fresh), "transient result does not alter expression equality");
    auto copied = cast<e::ScalarSubquery>(node->clone());
    check(copied && !copied->updated() && copied->expr_id() == node->expr_id(), "source copy resets transient scalar result");
    auto changed = cast<e::ScalarSubquery>(node->with_new_plan(source(one)));
    check(!changed->updated() && changed->expr_id() == node->expr_id(), "withNewPlan resets result and preserves ExprId");
    auto canonical = cast<e::ScalarSubquery>(node->canonicalized());
    check(canonical && canonical->expr_id() == c::ExprId(0) && !canonical->updated(), "canonical copy resets result and ExprId");
    check(canonical->fast_equals(*fresh->canonicalized()), "canonical scalar comparison ignores original ExprId");
    rejects([&] { canonical->update_result(); }, "canonicalized plan");
    rejects([&] { node->with_new_children({make<c::Literal>(d::Value::INTEGER(1))}); }, "children");
    auto no_runtime = make<e::ScalarSubquery>(subquery, c::ExprId(902));
    rejects([&] { no_runtime->update_result(); }, "single-value provider unavailable");
    check(!no_runtime->updated(), "missing provider cannot publish an empty or fake value");
    for (const std::string sql : {"SELECT NULL::INTEGER value", "SELECT 'native text'::VARCHAR value", "SELECT 'X' COLLATE NOCASE value", "SELECT [1,2,NULL]::INTEGER[] value", "SELECT {'a':1::INTEGER,'b':'x'::VARCHAR} value"}) {
        auto rows = collect(lease, sql);
        auto value = make<e::ScalarSubquery>(source(rows), c::ExprId::new_expr_id(), runtime);
        try {
            value->update_result();
        } catch (const std::exception &error) {
            throw std::runtime_error(sql + ": " + error.what());
        }
        d::Value expected;
        lemo::native_subquery_result_data(*rows)->for_each_chunk([&](const d::DataChunk &batch) {
            if (batch.size()) expected = batch.GetValue(0, 0).WithType(batch.data[0].GetType());
        });
        const auto actual = compiler.evaluate_constant(value->to_literal());
        check(value->to_literal()->data_type().EqualsIncludingCollation(rows->types()[0]) &&
            actual.type().EqualsIncludingCollation(expected.type()) &&
            d::Value::NotDistinctFrom(actual, expected) &&
            c::same_type_annotations(value->type_annotations(), value->to_literal()->type_annotations()),
            "native NULL/string/collation/list/struct scalar and annotations are preserved without casting");
    }
    auto empty_rows = collect(lease, "SELECT 'empty'::VARCHAR value WHERE false");
    auto empty = make<e::ScalarSubquery>(source(empty_rows), c::ExprId(903));
    empty->update_result();
    const auto null = compiler.evaluate_constant(empty->to_literal());
    check(empty->updated() && null.IsNull() && null.type() == d::LogicalType::VARCHAR, "completed empty scalar yields typed NULL");
    auto two_rows = collect(lease, "SELECT * FROM (VALUES (1),(2)) t(value)");
    c::Origin origin;
    origin.sql_text = std::make_shared<const std::u16string>(u"select (select value from t)");
    origin.start_index = 7; origin.stop_index = 26;
    auto two = c::CurrentOrigin::with_origin(origin, [&] { return make<e::ScalarSubquery>(source(two_rows), c::ExprId(904), runtime); });
    bool cardinality = false;
    try { two->update_result(); }
    catch (const e::ScalarSubqueryTooManyRows &error) {
        cardinality = error.condition == "SCALAR_SUBQUERY_TOO_MANY_ROWS" && error.sql_state == "21000" &&
            !error.fragment.empty() && !error.context_summary.empty() && two->get_context_or_null() &&
            error.fragment == two->get_context_or_null()->fragment();
        auto access = c::CurrentAccess::get();
        auto failure = c::PlanningFailure::capture_current(access);
        try { c::PlanningFailure::rethrow(access, failure); }
        catch (const e::ScalarSubqueryTooManyRows &restored) { check(restored.fragment == error.fragment, "cardinality failure preserves copied context"); }
    }
    check(cardinality && !two->updated(), "two-row scalar error stays structured and does not publish a value");
    auto repeated = make<e::ScalarSubquery>(make<e::ReusedSubqueryExec>(two->plan()), c::ExprId(911), runtime);
    bool reused_cardinality = false;
    try { repeated->update_result(); }
    catch (const e::ScalarSubqueryTooManyRows &error) { reused_cardinality = error.sql_state == "21000"; }
    check(reused_cardinality && !repeated->updated() && !two->updated(),
        "a reused two-row result must still fail cardinality without publishing a scalar");
    c::Origin dataframe_origin;
    dataframe_origin.stack_trace = std::make_shared<const std::vector<c::StackTraceElement>>();
    dataframe_origin.foreign_error_context = std::make_pair(std::u16string(u"scalar()"), std::u16string(u"query.cpp:17"));
    auto dataframe = c::CurrentOrigin::with_origin(dataframe_origin, [&] {
        return make<e::ScalarSubquery>(source(two_rows), c::ExprId(910), runtime);
    });
    bool dataframe_context = false;
    try { dataframe->update_result(); }
    catch (const e::ScalarSubqueryTooManyRows &error) {
        dataframe_context = error.fragment == u"scalar()" && error.context_summary.find(u"query.cpp:17") != std::u16string::npos;
    }
    check(dataframe_context && dataframe->get_context_or_null()->context_type() == c::QueryContextType::DataFrame,
        "source SupportQueryContext preserves foreign call-site diagnostics without a graph capture");
    auto wide = collect(lease, "SELECT 1::INTEGER a,2::INTEGER b");
    rejects([&] { make<e::ScalarSubquery>(source(wide), c::ExprId(905), runtime); }, "exactly one output column");
    auto failing = make<e::ScalarSubquery>(source(one, make<CollectionBackend>(one, true)), c::ExprId(906), runtime);
    rejects([&] { failing->update_result(); }, "original scalar collection error");
    check(!failing->updated(), "original collection failure does not become a result");
    auto retry = make<e::ScalarSubquery>(make<e::ReusedSubqueryExec>(failing->plan()), c::ExprId(912), runtime);
    retry->update_result();
    check(!failing->updated() && retry->to_literal()->value().GetValue<int32_t>() == 42,
        "a reused producer retries collection without modifying the failed consumer");
    failing->update_result();
    check(failing->updated() && failing->to_literal()->value().GetValue<int32_t>() == 42,
        "failed completed-result acquisition can retry without caching a fake terminal value");
    auto unavailable = make<e::SubqueryExec>("no-backend", make<e::EmptyRelationExec>(make<c::LocalRelation>(
        c::LogicalPlan::Attributes{make<c::AttributeReference>("v", d::LogicalType::INTEGER)})), 2);
    auto missing = make<e::ScalarSubquery>(unavailable, c::ExprId(907), runtime);
    rejects([&] { missing->update_result(); }, "backend");
    check(!missing->updated(), "actual uninstalled backend remains a visible failure");
}
void scalar_lifetime() {
    d::DuckDB database(nullptr);
    std::weak_ptr<d::Connection> connection;
    e::PlanningHeapHost host;
    e::PlanningRoot<const e::ScalarSubquery> root;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto lease = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        connection = lease.get();
        auto node = make<e::ScalarSubquery>(source(collect(lease, "SELECT 17::INTEGER value")), c::ExprId(908),
            make<lemo::NativeScalarSubqueryRuntime>());
        node->update_result(); root = access.export_root(node);
    });
    host.collect();
    check(!connection.expired(), "scalar plan/backend/result graph retains actual native backing across frames and GC");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto node = access.borrow(root);
        check(node->updated() && node->to_literal()->value().GetValue<int32_t>() == 17, "prepared scalar remains available across GC");
    });
    root.reset(); host.collect();
    check(connection.expired(), "last scalar graph root releases completed native backing");
    host.close();
}
} // namespace

TEST(SparkScalarSubquery, ScalarContract) {
    lemo::test::physical::owner_run([] {
        scalar_contract();
    });
}

TEST(SparkScalarSubquery, ScalarLifetime) {
    scalar_lifetime();
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
