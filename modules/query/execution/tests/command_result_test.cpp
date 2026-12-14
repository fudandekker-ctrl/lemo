#include "gtest_runner.hpp"
#include "completed_native_fixture.hpp"
#include "lemo/execution/command_result.hpp"
#include "lemo/execution/command_result_exec.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/spark_strategies.hpp"
#include "lemo/execution/sql_execution.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include <algorithm>
#include <iostream>

// Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// sql/core/.../logical/CommandResult.scala and execution/CommandResultExec.scala.
// Actual native data, Context bus and RDD compute; no collect-driver substitute.
namespace command_result_fixture {
namespace e = lemo::execution;
namespace c = lemo::catalyst;
namespace d = duckdb;
using namespace lemo::test::completed;
using lemo::test::physical::cast;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F function, const std::string &message) {
    try { function(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("missing expected CommandResult refusal: " + message);
}
class Session final : public e::QueryExecutionSession {
    struct GCArgs { std::tuple<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const e::SparkPlanRDDBackend>> fields; };
    friend struct c::NodeFactory<Session>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::SparkPlanRDDBackend::Ptr backend) {
        return {{c::qualify_native(c::NativeSQLConfLease::create()), access.member(backend)}};
    }
public:
    Session(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args.fields)) {}
    struct Scope final : ActiveScope {
        explicit Scope(lemo::sql::internal::SQLConf::Ptr conf) : conf_(std::move(conf)) {}
        lemo::sql::internal::SQLConf::ExistingScope conf_;
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(fields_.get<0>().get().get()); }
    int32_t leaf_node_default_parallelism() const override { return 3; }
    e::PlanningBorrow<const c::Analyzer> analyzer() const override { throw std::logic_error("completed result never analyzes"); }
    e::PlanningBorrow<const c::Optimizer> optimizer() const override { throw std::logic_error("completed result never optimizes"); }
    e::PlanningBorrow<const e::SparkPlanner> planner() const override { throw std::logic_error("completed result adapter test never plans"); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return fields_.get<0>().get().get(); }
    e::SparkPlanRDDBackend::Ptr native_rdd_backend() const override { return c::CurrentAccess::get().local(fields_.get<1>()); }
    LogicalRules plan_normalization_rules() const override { return {}; }
    LogicalPtr use_cached_data(LogicalPtr plan) const override { return plan; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override {}
    void analysis_error(e::QueryExecution::Ptr, c::PlanningFailure::Ptr) const override { throw std::logic_error("completed result never analyzes"); }
    void Trace(cppgc::Visitor *visitor) const override { QueryExecutionSession::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const e::SparkPlanRDDBackend>> fields_;
};

std::vector<int64_t> values(lemo::NativeBatchIteratorPtr iterator) {
    std::vector<int64_t> result;
    while (iterator->has_next()) {
        const auto batch = iterator->next();
        for (d::idx_t i = 0; i < batch->size(); ++i) result.push_back(batch->GetValue(0, i).GetValue<int64_t>());
    }
    return result;
}
void driver_events(const std::shared_ptr<Host> &host, int64_t id, const std::vector<int64_t> &expected) {
    const auto events = host->listener_bus()->queued_events();
    check(events && events->size() == expected.size(), "actual shared Context bus retains exactly the source driver updates");
    for (size_t i = 0; i < expected.size(); ++i) {
        const auto event = std::dynamic_pointer_cast<const e::ui::SparkListenerDriverAccumUpdates>(events->at(i));
        check(event && event->execution_id == 91 && event->accum_updates == std::vector<std::pair<int64_t,int64_t>>{{id, expected[i]}},
            "driver events contain cumulative values for the exact registered metric and execution ID");
    }
}
void logical_description_contracts() {
    d::DuckDB database(nullptr);
    auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    std::string query = "SELECT ", different_query = "SELECT ";
    for (int i = 0; i < 27; ++i) {
        if (i) { query += ','; different_query += ','; }
        query += std::to_string(i) + "::INTEGER";
        different_query += std::to_string(i + 100) + "::INTEGER";
    }
    const auto rows = lemo::collected_native_plan_result(native_rows(connection, query));
    auto output = attributes(rows);
    for (size_t i = 0; i < output.size(); ++i) output[i] = output[i]->with_name("command_" + std::to_string(i));
    const auto logical = make<c::LocalRelation>(output);
    const auto physical = make<e::EmptyRelationExec>(logical);
    c::Origin origin; origin.line = 74;
    const auto node = c::CurrentOrigin::with_origin(origin, [&] { return make<c::CommandResult>(output, logical, physical, rows); });
    const c::TreeNodeTag<std::string> tag{"command-result-description"}; node->set_tag_value(tag, std::string("kept"));
    const auto clone = cast<c::CommandResult>(node->clone());
    check(clone && clone->fast_equals(*node) && clone->hash_code() == node->hash_code() && clone->rows() == rows &&
        clone->command_logical_plan() == logical && clone->command_physical_plan() == physical && clone->origin().line == 74 && clone->get_tag_value(tag) == "kept",
        "source four Product fields remain held across generic clone, with Origin/tags");
    check(node->expressions().size() == 27 && node->children().empty() && node->inner_children().size() == 1 &&
        node->inner_children().front() == logical && node->references().empty() && node->resolved(), "output declarations are expressions, only logical provenance is innerChild");
    check(node->as_code().find("command_26") != std::string::npos && node->as_code().find("CompletedNativeRows(count=1)") != std::string::npos &&
        node->to_json().find("commandLogicalPlan") != std::string::npos && node->to_json().find("commandPhysicalPlan") != std::string::npos &&
        node->to_json().find("command_26") != std::string::npos && node->to_json().find("nativeRowCount") != std::string::npos,
        "diagnostics retain all output fields and actual LP/PP provenance with opaque completed-row metadata");
    const auto different_rows = lemo::collected_native_plan_result(native_rows(connection, different_query));
    const auto different = make<c::CommandResult>(output, logical, physical, different_rows);
    check(node->hash_code() == different->hash_code() && !node->fast_equals(*different), "native value equality resolves same-shape data hash collisions");
    const auto rewritten = cast<c::CommandResult>(node->map_expressions([](const c::Expression::Ptr &expression) { return cast<c::Attribute>(expression)->with_name("renamed"); }));
    check(rewritten && rewritten->rows() == rows && rewritten->command_logical_plan() == logical && rewritten->command_physical_plan() == physical &&
        rewritten->output().back()->name() == "renamed" && rewritten->output().back()->expr_id() == output.back()->expr_id(), "expression rewrites retain completed data and both provenance fields");
    const auto stats = node->compute_stats({});
    check(stats.size_in_bytes == c::EstimationUtils::get_size_per_row(output) && !stats.row_count, "source stats contain byte size only");
    rejects([&] { make<c::CommandResult>(output, c::LogicalPlan::Ptr{}, physical, rows); }, "actual command provenance");
}
void contracts() {
    d::DuckDB database(nullptr);
    auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    const auto rows = lemo::collected_native_plan_result(native_rows(connection, "SELECT i::BIGINT id FROM range(10) t(i)"));
    const auto output = attributes(rows);
    const auto logical = make<c::LocalRelation>(output);
    const auto physical = make<e::EmptyRelationExec>(logical);
    const auto services = Services::create();
    const auto backend = make<lemo::NativeSparkPlanRDDBackend>(lemo::NativePlanningServicesAttachment::from(c::qualify_native(services)));
    const auto session = make<Session>(backend);
    check(session->spark_context() == services->spark_context(), "Session obtains the actual backend Context");
    const auto command = make<c::CommandResult>(output, logical, physical, rows);
    const auto plan = make<e::CommandResultExec>(output, physical, rows, session);
    check(command->children().empty() && command->inner_children().size() == 1 && command->inner_children()[0] == logical,
        "logical CommandResult is a leaf with only logical provenance as innerChild");
    check(plan->children().empty() && plan->inner_children().size() == 1 && plan->inner_children()[0] == physical,
        "physical CommandResult is a leaf with only physical provenance as innerChild");
    check(command->output() == output && plan->output() == output && command->rows() == rows && plan->rows() == rows,
        "both layers preserve exact completed data and output identity");
    const auto stats = command->compute_stats({});
    check(stats.size_in_bytes == c::EstimationUtils::get_size_per_row(output) * 10 && !stats.row_count,
        "source statistics contain row-width times completed length, without inventing rowCount");
    const auto logical_copy = cast<c::CommandResult>(command->clone());
    const auto copy = cast<e::CommandResultExec>(plan->clone());
    const auto canonical = cast<e::CommandResultExec>(plan->canonicalized());
    const auto logical_canonical = cast<c::CommandResult>(command->canonicalized());
    check(logical_copy->rows() == rows && logical_copy->command_logical_plan() == logical && logical_copy->command_physical_plan() == physical &&
        copy->rows() == rows && copy->command_physical_plan() == physical && canonical->rows() == rows && canonical->command_physical_plan() == physical &&
        logical_canonical->rows() == rows && logical_canonical->command_logical_plan() == logical,
        "copy and canonicalization retain transient data and provenance through managed Members");
    check(command->same_result(*logical_copy) && plan->same_result(*copy), "copies preserve source equality");
    auto unequal = make<e::CommandResultExec>(output, physical,
        lemo::collected_native_plan_result(native_rows(connection, "SELECT (i+1)::BIGINT id FROM range(10) t(i)")), session);
    check(!plan->same_result(*unequal), "same length and output cannot erase different completed values");
    const auto strategy = make<e::BasicOperators>();
    rejects([&] { strategy->apply(command); }, "active query Session");
    {
        auto active = session->activate_query();
        const auto candidates = strategy->apply(command);
        check(candidates.size() == 1, "BasicOperators selects the completed command under the actual active Session");
        const auto selected = cast<e::CommandResultExec>(candidates[0]);
        check(selected && selected->rows() == rows && selected->command_physical_plan() == physical && selected->output() == output,
            "strategy selection preserves actual completed data and provenance without replanning");
    }
    check(!e::QueryExecutionSession::active_session(), "query activation restores the prior Session");
    auto context = services->host();
    context->set_local_property(e::SQLExecution::EXECUTION_ID_KEY, "91");
    const auto metric = plan->num_output_rows_metric();
    check(metric == plan->num_output_rows_metric() && metric->value() == 0 && copy->num_output_rows_metric()->id() != metric->id(),
        "source lazy metric is stable per plan and copies have fresh metric state");
    check(values(plan->execute_to_iterator()) == std::vector<int64_t>({0,1,2,3,4,5,6,7,8,9}), "iterator reads exact native rows");
    check(metric->value() == 0, "source executeToIterator does not count driver rows");
    driver_events(context, metric->id(), {});
    check(plan->execute_collect() == rows, "executeCollect reuses the completed native snapshot");
    check(values(plan->execute_take(2)->to_iterator()) == std::vector<int64_t>({0,1}), "take retains the leading rows");
    check(values(plan->execute_tail(3)->to_iterator()) == std::vector<int64_t>({7,8,9}), "tail retains the trailing rows in original order");
    check(plan->execute_take(-1)->row_count() == 0 && plan->execute_tail(0)->row_count() == 0, "source Seq bounded collection handles nonpositive limits");
    driver_events(context, metric->id(), {10,12,15,15,15});
    check(metric->value() == 15, "collect/take/tail cumulatively count only returned rows");
    rejects([&] { plan->execute_collect_iterator(); }, "backend unavailable");
    check(metric->value() == 15,
        "source collectIterator requires the actual generic collector without dispatching CommandResult executeCollect");
    driver_events(context, metric->id(), {10,12,15,15,15});
    const auto rdd = plan->execute();
    check(rdd == plan->execute() && rdd->region() == plan && rdd->inputs().empty(), "execute caches the actual completed-result RDD with its true region");
    e::seal_native_rdd_compute(rdd);
    const auto core = rdd->core();
    const auto partitions = core->partitions();
    check(partitions->size() == 3 && core->dependencies()->empty(), "actual parallelize uses min(rowCount, explicit leaf parallelism)");
    int64_t next = 0;
    for (size_t i = 0; i < partitions->size(); ++i) {
        auto metrics = lemo::executor::TaskMetrics::empty();
        auto task = std::make_shared<Task>(int32_t(i), 3, metrics);
        const auto iterator = core->iterator(*partitions->at(i), *task);
        uint64_t count = 0;
        while (iterator->has_next()) {
            const auto batch = iterator->next(); count += batch->size();
            for (d::idx_t row = 0; row < batch->size(); ++row)
                check(batch->GetValue(0,row).GetValue<int64_t>() == next++, "RDD partition compute preserves exact source row order");
        }
        check(count == (i == 2 ? 4U : 3U), "source parallel collection balances row ranges rather than batch counts");
        const auto accumulators = metrics->accumulators();
        const auto found = std::find_if(accumulators.begin(), accumulators.end(), [&](const auto &value) { return value->id() == metric->id(); });
        check(found != accumulators.end() && *found != metric && !(*found)->is_at_driver_side(), "actual TaskContext registers a distinct reset metric with the source ID");
        const auto local = std::dynamic_pointer_cast<e::metric::SQLMetric>(*found);
        check(local && local->value() == int64_t(count), "actual native batch emission updates only its task-local metric");
    }
    check(next == 10 && metric->value() == 15, "Task compute cannot mutate the driver metric or imply a transport merge");
    driver_events(context, metric->id(), {10,12,15,15,15});
    auto small = make<e::CommandResultExec>(output, physical, rows->take(2), session);
    check(small->execute()->core()->partitions()->size() == 2, "partition count is bounded by actual nonempty row count");
    auto empty_rows = rows->take(0);
    auto empty = make<e::CommandResultExec>(output, physical, empty_rows, session);
    auto empty_logical = make<c::CommandResult>(output, logical, physical, empty_rows);
    check(empty->execute()->core()->partitions()->empty() && empty->execute_collect() == empty_rows && empty->num_output_rows_metric()->value() == 0,
        "empty source result is an actual zero-partition emptyRDD and collect counts zero");
    check(empty_logical->compute_stats({}).size_in_bytes == 0 && empty->arg_string(25).find("<empty>") != std::string::npos,
        "source empty logical size is zero and physical display retains its empty marker");
}
void lifetime() {
    d::DuckDB database(nullptr);
    e::PlanningHeapHost host;
    e::PlanningRoot<const c::CommandResult> logical_root;
    e::PlanningRoot<const e::CommandResultExec> physical_root;
    std::weak_ptr<d::Connection> native;
    lemo::NativeBatchIteratorPtr cursor;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database)); native = connection.get();
        auto rows = lemo::collected_native_plan_result(native_rows(connection, "SELECT i::BIGINT FROM range(3000) t(i)"));
        auto output = attributes(rows);
        auto logical = make<c::LocalRelation>(output);
        auto physical = make<e::EmptyRelationExec>(logical);
        auto backend = make<lemo::NativeSparkPlanRDDBackend>(lemo::NativePlanningServicesAttachment::from(c::qualify_native(Services::create())));
        logical_root = access.export_root(make<c::CommandResult>(output, logical, physical, rows));
        physical_root = access.export_root(make<e::CommandResultExec>(output, physical, rows, make<Session>(backend)));
    });
    host.collect();
    host.invoke([&](e::PlanningOwnerAccess &access) {
        const auto logical = access.borrow(logical_root);
        const auto physical = access.borrow(physical_root);
        check(logical->rows() == physical->rows() && logical->command_physical_plan() == physical->command_physical_plan() &&
            logical->inner_children().size() == 1 && physical->inner_children().size() == 1,
            "managed logical and physical Members retain exact data and provenance across GC");
        cursor = physical->execute_to_iterator();
    });
    logical_root.reset(); physical_root.reset(); host.collect(); host.close();
    check(!native.expired() && cursor->has_next(), "external native cursor survives command graph and owner destruction");
    auto batch = cursor->next(); cursor->close(); cursor.reset();
    check(!native.expired() && batch->GetValue(0,0).GetValue<int64_t>() == 0, "returned batch independently retains its native allocator");
    batch.reset(); check(native.expired(), "last external native result batch releases the original Connection");
}
} // namespace command_result_fixture

TEST(CommandResult, LogicalDescriptionContracts) {
    lemo::test::physical::owner_run([] {
        command_result_fixture::logical_description_contracts();
    });
}

TEST(CommandResult, Contracts) {
    lemo::test::physical::owner_run([] {
        command_result_fixture::contracts();
    });
}

TEST(CommandResult, Lifetime) {
    command_result_fixture::lifetime();
}


TEST(CommandResult, NativeBackendRejectsInvalidResultShapeAndSliceCounts) {
    lemo::test::physical::owner_run([] {
        using namespace command_result_fixture;
        d::DuckDB database(nullptr);
        auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        auto rows = lemo::collected_native_plan_result(native_rows(connection, "SELECT 7::BIGINT AS k"));
        auto output = attributes(rows);
        auto logical = make<c::LocalRelation>(output);
        auto physical = make<e::EmptyRelationExec>(logical);
        auto backend = make<lemo::NativeSparkPlanRDDBackend>(
            lemo::NativePlanningServicesAttachment::from(c::qualify_native(Services::create())));
        rejects([&] { backend->completed_result_rdd({}, rows, 1); }, "actual region and native rows");
        rejects([&] { backend->completed_result_rdd(physical, {}, 1); }, "actual region and native rows");
        for (int32_t slices : {-1, 0}) {
            rejects([&] { backend->completed_result_rdd(physical, rows, slices); }, "legal slice count");
        }
        auto no_columns = make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{}));
        rejects([&] { backend->completed_result_rdd(no_columns, rows, 1); }, "output width differs");
        auto wrong = make<c::AttributeReference>("k", d::LogicalType::VARCHAR, true);
        auto wrong_types = make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{wrong}));
        rejects([&] { backend->completed_result_rdd(wrong_types, rows, 1); }, "output native type differs");
        const auto valid = backend->completed_result_rdd(physical, rows, 2);
        check(valid && valid->region() == physical && valid->core()->partitions()->size() == 2,
            "backend accepts explicit slices after refusing invalid metadata");
        auto empty = backend->completed_result_rdd(physical, rows->take(0), 0);
        check(empty && empty->core()->partitions()->empty(), "zero slices are legal for an actual empty result");
    });
}

TEST(CommandResult, NativeBackendRejectsPartitionFromAnotherCompletedResult) {
    lemo::test::physical::owner_run([] {
        using namespace command_result_fixture;
        d::DuckDB database(nullptr);
        auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        auto rows = lemo::collected_native_plan_result(native_rows(connection, "SELECT 7::BIGINT AS k"));
        auto physical = make<e::EmptyRelationExec>(make<c::LocalRelation>(attributes(rows)));
        auto backend = make<lemo::NativeSparkPlanRDDBackend>(
            lemo::NativePlanningServicesAttachment::from(c::qualify_native(Services::create())));
        const auto first = backend->completed_result_rdd(physical, rows, 1)->core();
        const auto second = backend->completed_result_rdd(physical, rows, 1)->core();
        const auto own = first->partitions(); const auto foreign = second->partitions();
        check(own->size() == 1 && foreign->size() == 1, "actual result cores have one partition each");
        auto task = std::make_shared<Task>(0, 1, lemo::executor::TaskMetrics::empty());
        rejects([&] { first->compute(*foreign->front(), *task); }, "foreign partition");
        auto cursor = first->compute(*own->front(), *task);
        check(cursor && cursor->has_next(), "foreign partition refusal does not poison the actual owned partition");
        const auto batch = cursor->next();
        check(batch && batch->size() == 1 && batch->GetValue(0, 0).GetValue<int64_t>() == 7 && !cursor->has_next(),
            "owned partition still exposes the original immutable native result");
    });
}

int main(int argc, char **argv) {
    lemo::test::initialize_planner_conf();
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
