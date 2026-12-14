#include "gtest_runner.hpp"
#include "../../../query/execution/tests/completed_native_fixture.hpp"
#include "lemo/cli/native_plan_result.hpp"
#include "lemo/cli/native_subquery_result.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/execution/command_result_exec.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "../../../query/execution/tests/managed_physical_fixture.hpp"
#include "../../../query/catalyst/tests/planner_conf_fixture.hpp"
#include "../../../query/rdd/tests/context_fixture.hpp"
#include <iostream>
#include <type_traits>
#include <limits>
#include <algorithm>
#include <duckdb/common/vector_operations/vector_operations.hpp>

// Spark 4.0.1 SparkPlan.scala collect/take/tail/toIterator and
// QueryExecutionSuite SPARK-35378; DuckDB 2.0.0 native slice/copy/collection scan.
// This fixture consumes actual completed native data and actual source RDD
// partitions. It does not certify network collection or TaskMetrics transport.
namespace completed_fixture {
namespace e = lemo::execution;
namespace c = lemo::catalyst;
namespace d = duckdb;
using lemo::test::physical::make;
using lemo::test::physical::cast;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
template<class F> void rejects(F function, const std::string &text) {
    try { function(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("missing completed-result refusal: " + text);
}
using namespace lemo::test::completed;
e::SparkPlan::Ptr region(e::CollectedPlanResult::Ptr rows) { return make<e::EmptyRelationExec>(make<c::LocalRelation>(attributes(rows))); }
class Input final : public e::LeafExecNode {
    using StoredOutput = typename c::FieldCodec<Attributes>::Stored;
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const e::CollectedPlanResult>, cppgc::Member<const lemo::NativeSparkPlanRDDBackend>, StoredOutput> fields; };
    friend struct c::NodeFactory<Input>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::CollectedPlanResult::Ptr rows,
            e::PlanningBorrow<const lemo::NativeSparkPlanRDDBackend> backend, Attributes output = {}) {
        if (output.empty()) output = attributes(rows);
        return {prepare_base(access), {access.member(rows), access.member(backend), c::FieldCodec<Attributes>::store(access, output)}};
    }
public:
    Input(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    e::CollectedPlanResult::Ptr rows() const { return c::CurrentAccess::get().local(fields_.get<0>()); }
    Attributes output() const override { auto access = c::CurrentAccess::get(); return c::FieldRead<StoredOutput>::read(access, fields_.get<2>()); }
    std::string node_name() const override { return "CompletedInputFixture"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
    mutable int executions = 0;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("completed fixture is a leaf");
        return make<Input>(rows(), c::CurrentAccess::get().local(fields_.get<1>()), output());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("completed fixture has no expression arguments");
        return copy_with_children({});
    }
    bool same_parameters(const e::SparkPlan &other) const override {
        return rows() == static_cast<const Input &>(other).rows();
    }
    size_t parameter_hash() const override { return 0; }
    e::PlanningRDD::Ptr do_execute() const override {
        ++executions;
        return c::CurrentAccess::get().local(fields_.get<1>())->completed_result_rdd(local_self<e::SparkPlan>(), rows(), 1);
    }
private:
    c::PlanningFields<cppgc::Member<const e::CollectedPlanResult>, cppgc::Member<const lemo::NativeSparkPlanRDDBackend>, StoredOutput> fields_;
};
class ReadyBackend final : public e::SparkPlanRDDBackend {
    struct GCArgs { cppgc::Member<const e::CollectedPlanResult> rows; };
    friend struct c::NodeFactory<ReadyBackend>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::CollectedPlanResult::Ptr rows) { return {access.member(rows)}; }
public:
    ReadyBackend(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : SparkPlanRDDBackend(access), rows_(args.rows) {}
    void Trace(cppgc::Visitor *visitor) const override { SparkPlanRDDBackend::Trace(visitor); visitor->Trace(rows_); }
    e::CollectedPlanResult::Ptr collect_plan_ready(e::SparkPlan::Ptr plan, BatchRDDPtr rdd) const override {
        check(rdd && rdd->region() == plan, "collect must consume the exact actual execution RDD");
        return c::CurrentAccess::get().local(rows_);
    }
    e::CollectedPlanResult::Ptr take_plan_ready(e::SparkPlan::Ptr plan, BatchRDDPtr rdd, int32_t count, bool tail) const override {
        check(count == 0 ? !rdd : bool(rdd && rdd->region() == plan), "zero take must avoid execution; nonzero take uses its exact RDD");
        const auto rows = c::CurrentAccess::get().local(rows_); return tail ? rows->tail(count) : rows->take(count);
    }
    e::CollectedPlanResult::IteratorPtr plan_iterator_ready(e::SparkPlan::Ptr plan, BatchRDDPtr rdd) const override {
        check(rdd && rdd->region() == plan, "iterator must use its exact actual execution RDD");
        return c::CurrentAccess::get().local(rows_)->to_iterator();
    }
    BatchRDDPtr data_source(e::PlanningBorrow<const e::datasources::v2::BatchScanExec>) const override { throw std::logic_error("unused scan"); }
    BatchRDDPtr project(e::PlanningBorrow<const e::ProjectExec>, BatchRDDPtr) const override { throw std::logic_error("unused project"); }
    BatchRDDPtr filter(e::PlanningBorrow<const e::FilterExec>, BatchRDDPtr) const override { throw std::logic_error("unused filter"); }
private:
    cppgc::Member<const e::CollectedPlanResult> rows_;
};
class Session final : public e::QueryExecutionSession {
    struct GCArgs { std::tuple<c::QualifiedNative<c::NativeSQLConfLease>, cppgc::Member<const e::SparkPlanRDDBackend>> fields; };
    friend struct c::NodeFactory<Session>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::SparkPlanRDDBackend::Ptr backend) {
        return {{c::qualify_native(c::NativeSQLConfLease::create()), access.member(backend)}};
    }
public:
    Session(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : QueryExecutionSession(access), fields_(std::move(args.fields)) {}
    struct Scope final : ActiveScope {};
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(); }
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
// Expected values come directly from the fixed SQL input, without calling slice().
void check_row_values(e::CollectedPlanResult::Ptr result,int64_t start,uint64_t count) {
    check(result && result->row_count()==count,"fixed expected row domain");
    const auto cursor=result->to_iterator();
    uint64_t seen=0;
    while(cursor->has_next()) {
        const auto batch=cursor->next();
        check(batch && batch->ColumnCount()==4 && batch->size()>0 && batch->size()<=count-seen,"fixed expected batch domain");
        for(d::idx_t row=0;row<batch->size();++row) {
            check(seen<count,"iterator emitted rows beyond its fixed expected domain");
            const auto id=start+int64_t(seen++);
            const auto actual_id=batch->GetValue(0,row),text=batch->GetValue(1,row);
            check(actual_id.type()==d::LogicalType::BIGINT && actual_id.GetValue<int64_t>()==id,
                "completed rows retain exact independently expected IDs and order");
            check(text.type()==d::LogicalType::VARCHAR && (id%7==0 ? text.IsNull() :
                !text.IsNull() && text.GetValue<std::string>()=="v"+std::to_string(id)),
                "completed rows retain independently expected NULL and string values");
            const auto list=batch->GetValue(2,row),record=batch->GetValue(3,row);
            check(!list.IsNull() && !record.IsNull(),"completed containers retain non-NULL identity");
            const auto &elements=d::ListValue::GetChildren(list);
            const auto &fields=d::StructValue::GetChildren(record);
            check(elements.size()==2 && elements[0]==d::Value::BIGINT(id) && elements[1].IsNull(),
                "completed LIST retains its expected value and NULL element");
            check(fields.size()==2 && fields[0]==d::Value::BIGINT(id) &&
                fields[1]==d::Value("x"+std::to_string(id)),"completed STRUCT retains its expected fields");
        }
    }
    check(seen==count,"completed iterator omitted independently expected rows");
}
void data_contract() {
    static_assert(std::is_same_v<e::CollectedPlanResult, e::CollectedSubqueryResult>, "subquery compatibility must retain the exact same completed-result role");
    d::DuckDB database(nullptr);
    const auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    const auto data = native_rows(connection,
        "SELECT i::BIGINT id, CASE WHEN i%7=0 THEN NULL ELSE 'v'||i END txt,[i,NULL] xs,{'n':i,'s':'x'||i} st FROM range(5003) t(i) ORDER BY i");
    const auto result = lemo::collected_native_plan_result(data);
    check(result && result->row_count() == 5003 && result->types().size() == 4, "actual native completed collection retains row and column counts");
    check(result->slice(0, result->row_count()) == result, "full slice reuses the completed result identity");
    const auto prefix=result->take(2051);check(bool(prefix),"take returns a completed result");
    auto copied_batches = prefix->to_iterator();
    data->for_each_chunk([&](const d::DataChunk &expected) {
        check(copied_batches->has_next(), "native result iterator preserves each bounded scan batch");
        const auto actual = copied_batches->next();
        check(actual && actual->size() == expected.size() && actual->ColumnCount() == expected.ColumnCount(), "native batch copy preserves its row and column domain");
        for (d::idx_t column = 0; column < expected.ColumnCount(); ++column)
            check(d::VectorOperations::NotDistinctFrom(actual->data[column], expected.data[column], nullptr,
                expected.size(), nullptr, nullptr) == expected.size(), "native copy preserves NULL/string/LIST/STRUCT values exactly");
    }, 2051);
    check(!copied_batches->has_next(), "bounded iterator has no extra rows after the independent native scan");
    for (const int32_t count : {-1, 0, 1, 2051, 6000}) {
        const auto size = uint64_t(std::max(0, std::min(5003, count)));
        const auto take = result->take(count), tail = result->tail(count);
        check(take && tail && take->row_count() == size && tail->row_count() == size, "take/tail preserve source negative/zero/truncated counts");
        check(lemo::native_plan_result_data(*take)->shares_backing(*data) &&
            lemo::native_plan_result_data(*tail)->shares_backing(*data), "result slices share immutable native collection backing without a new result store");
        check_row_values(take,0,size);
        check_row_values(tail,int64_t(5003-size),size);
        auto expected = data->slice(0, size);
        check(lemo::native_plan_result_data(*take)->equals(*expected), "native prefix slice preserves every value and type");
        expected = data->slice(5003 - size, size);
        check(lemo::native_plan_result_data(*tail)->equals(*expected), "native suffix slice preserves order across batch boundaries");
    }
    auto middle = result->slice(2045, 30);
    check_row_values(middle,2045,30);
    auto cursor = middle->to_iterator();
    check(cursor->has_next() && cursor->has_next(), "hasNext does not advance the native batch cursor");
    auto retained = cursor->next();
    check(retained && retained->size()>0 && retained->ColumnCount()==4,"middle cursor returns a nonempty typed batch");
    check(retained->GetValue(0, 0).GetValue<int64_t>() == 2045, "middle slice starts at its exact row offset");
    uint64_t seen = retained->size();
    while (cursor->has_next()) { const auto batch = cursor->next(); seen += batch->size(); }
    check(seen == 30 && retained->GetValue(0, 0).GetValue<int64_t>() == 2045, "retained native batch stays valid after later scans and EOF");
    rejects([&] { cursor->next(); }, "exhausted");
    cursor->close(); check(!cursor->has_next(), "explicit close is terminal and idempotent"); cursor->close();
    rejects([&] { result->slice(5004, 0); }, "exceeds");
    rejects([&] { result->slice(1, std::numeric_limits<uint64_t>::max()); }, "exceeds");
    auto nested = result->slice(2000, 100)->slice(45, 30);
    check_row_values(nested,2045,30);
    check(lemo::native_plan_result_data(*nested)->equals(*lemo::native_plan_result_data(*middle)), "nested read-only slices compose offsets without copying data");
    auto head = result->take(30);
    check(!lemo::native_plan_result_data(*head)->equals(*lemo::native_plan_result_data(*middle)), "sharing a backing does not make different row ranges equal");
}
void base_and_rdd_contract() {
    d::DuckDB database(nullptr);
    auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database));
    auto result = lemo::collected_native_plan_result(native_rows(connection, "SELECT i::BIGINT id FROM range(9) t(i) ORDER BY i"));
    auto services = Services::create();
    auto backend = make<lemo::NativeSparkPlanRDDBackend>(lemo::NativePlanningServicesAttachment::from(c::qualify_native(services)));
    auto input = make<Input>(result, backend);
    rejects([&] { input->execute_collect(); }, "backend unavailable");
    check(input->executions == 0, "missing collector cannot replay execution or fabricate an empty result");
    input->bind_rdd_backend(make<ReadyBackend>(result));
    check(input->execute_take(0)->row_count() == 0 && input->executions == 0, "generic zero take does not construct an execution RDD");
    check(input->execute_collect() == result && input->executions == 1, "generic collect consumes an actual execution RDD and exact completed native result");
    check(input->execute_take(3)->row_count() == 3 && input->execute_tail(2)->row_count() == 2 &&
        input->execute_take(-1)->row_count() == 0 && input->executions == 1, "bounded collection APIs preserve the single actual RDD execution cache");
    auto all = input->execute_collect_iterator();
    uint64_t count = 0; while (all.second->has_next()) count += all.second->next()->size();
    check(all.first == 9 && count == 9, "executeCollectIterator returns exact row count plus a real batch cursor");
    auto native = backend->completed_result_rdd(input, result, 3);
    check(native->region() == input && native->inputs().empty(), "completed RDD keeps its true physical region without a forged scan origin");
    e::seal_native_rdd_compute(native);
    const auto core = native->core();
    const auto partitions = core->partitions();
    check(partitions->size() == 3 && core->dependencies()->empty(), "parallel completed data has actual requested source RDD slices");
    int64_t expected = 0;
    for (const auto &partition : *partitions) {
        auto task = std::make_shared<Task>(partition->index(), 3);
        const auto iterator = core->iterator(*partition, *task);
        while (iterator->has_next()) {
            const auto batch = iterator->next();
            for (d::idx_t row = 0; row < batch->size(); ++row)
                check(batch->GetValue(0, row).GetValue<int64_t>() == expected++, "source parallel slices preserve complete row order");
        }
    }
    check(expected == 9, "completed result RDD covers each native row exactly once");
    auto cancelled = std::make_shared<Task>(0, 3); cancelled->mark_interrupted("completed result cancellation");
    rejects([&] { core->iterator(*partitions->at(0), *cancelled); }, "completed result cancellation");
    rejects([&] { backend->completed_result_rdd(input, result, 0); }, "legal slice count");
    auto other = backend->completed_result_rdd(input, result, 3)->core();
    auto task = std::make_shared<Task>(0, 3);
    rejects([&] { other->iterator(*partitions->at(0), *task); }, "foreign partition");
    auto empty = result->take(0);
    check(backend->completed_result_rdd(region(empty), empty, 0)->core()->partitions()->empty(), "source emptyRDD has zero actual partitions");
    auto session = make<Session>(backend);
    auto command = make<e::CommandResultExec>(attributes(result), input, result, session);
    auto metric = command->num_output_rows_metric();
    auto measured = backend->completed_result_rdd(command, result, 3)->core();
    uint64_t counted = 0;
    for (const auto &partition : *measured->partitions()) {
        auto metrics = lemo::executor::TaskMetrics::empty();
        auto context = std::make_shared<Task>(partition->index(), 3, metrics);
        auto iterator = measured->iterator(*partition, *context);
        uint64_t rows = 0; while (iterator->has_next()) rows += iterator->next()->size();
        const auto accumulators = metrics->accumulators();
        const auto found = std::find_if(accumulators.begin(), accumulators.end(), [&](const auto &value) { return value->id() == metric->id(); });
        check(found != accumulators.end() && *found != metric && !(*found)->is_at_driver_side(), "actual TaskContext registers a distinct reset task accumulator with the source ID");
        auto task_metric = std::dynamic_pointer_cast<e::metric::SQLMetric>(*found);
        check(task_metric && task_metric->value() == int64_t(rows), "native batch emission updates only its actual task-local numOutputRows");
        counted += rows;
    }
    check(counted == 9 && metric->value() == 0, "task metric counts all native rows without mutating the driver or claiming a network merge");
}
void native_lifetime() {
    d::DuckDB database(nullptr);
    e::PlanningHeapHost host;
    e::PlanningRoot<const e::CollectedPlanResult> root;
    std::weak_ptr<d::Connection> native;
    lemo::NativeBatchIteratorPtr cursor;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto connection = lemo::NativePlanningConnection::create(std::make_unique<d::Connection>(database)); native = connection.get();
        auto rows = lemo::collected_native_plan_result(native_rows(connection, "SELECT i::BIGINT id FROM range(3000) t(i) ORDER BY i"));
        root = access.export_root(rows->slice(2040, 32)); cursor = access.borrow(root)->to_iterator();
    });
    host.collect(); check(!native.expired(), "managed result slices retain their actual immutable native backing across frame and GC");
    root.reset(); host.collect(); host.close();
    check(cursor->has_next(), "external native cursor remains usable after its planning graph and owner close");
    auto batch = cursor->next();
    cursor->close(); cursor.reset();
    check(!native.expired() && batch && batch->size()>0 && batch->ColumnCount()==1 && batch->GetValue(0, 0).GetValue<int64_t>() == 2040,
        "returned native batch owns its allocator lifetime independently of the closed cursor");
    batch.reset(); check(native.expired(), "last returned batch releases the exact native Connection without a graph lease");
}
} // namespace completed_fixture

static void run_contract(int scenario) {
    lemo::test::initialize_planner_conf();
    if(scenario==0)lemo::test::physical::owner_run([] {completed_fixture::data_contract();});
    else if(scenario==1)lemo::test::physical::owner_run([] {completed_fixture::base_and_rdd_contract();});
    else if(scenario==2)completed_fixture::native_lifetime();
    else throw std::invalid_argument("unknown completed result case");
}

TEST(CompletedPlanResult, CompletedRowsAndRetainedNativeResult) {
    EXPECT_NO_THROW(run_contract(0));
}

TEST(CompletedPlanResult, BaseCollectionAndSourceRdd) {
    EXPECT_NO_THROW(run_contract(1));
}

TEST(CompletedPlanResult, NativeBackingLifetime) {
    EXPECT_NO_THROW(run_contract(2));
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
