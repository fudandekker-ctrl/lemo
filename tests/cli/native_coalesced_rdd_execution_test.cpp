#include <cstdlib>
#include <unistd.h>
#include "../registered_cluster_fixture.hpp"
#include "../native_query_fixture.hpp"
#include "cspark/cli/native_read_planning.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/cli/query_planning.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/basic_physical_operators.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/rdd/dependency.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/worker/server.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/table/parquet.hpp"
#include "cspark/executor/executor.hpp"
#include <algorithm>
#include <atomic>
#include <iostream>
#include <map>
#include <set>
#include <unordered_set>
#include <memory>
#include <string>
#include <vector>
namespace {
using namespace cspark;
namespace c = catalyst;
namespace e = execution;
namespace p = physical;
namespace d = duckdb;
namespace fs = std::filesystem;
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &message) {
    try { action(); } catch (const std::exception &error) {
        if(std::string(error.what()).find(message)!=std::string::npos)return;throw;
    }
    throw std::runtime_error("expected unsupported/invalid Coalesce boundary to reject");
}
struct Directory {
    fs::path path; bool success=false;
    Directory() {
        auto text=(fs::temp_directory_path()/"cspark-coalesced-rdd-ep-XXXXXX").string();
        if(!mkdtemp(text.data())) throw std::runtime_error("Coalesce fixture directory");path=text;
    }
    ~Directory() {
        if(success){std::error_code error;fs::remove_all(path,error);}
        else std::cerr<<"Coalesce fixture retained: "<<path<<'\n';
    }
};
// Real query runtime, each helper owns a distinct binding connection. No Task
// executor/lease provider is installed on this Master compilation path.
class Compile final : public NativeRDDCompileSession {
public:
    explicit Compile(std::shared_ptr<NativePlanningRuntime> runtime)
        : runtime_(std::move(runtime)), connection_(runtime_->database()) {}
    d::Connection &connection() override { return connection_; }
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    d::Connection connection_;
};
class Services final : public NativeRDDPlanningServices {
public:
    Services(std::shared_ptr<NativePlanningRuntime> runtime,std::shared_ptr<NativeSparkContext> context)
        : runtime_(std::move(runtime)), context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++compilations;return std::make_unique<Compile>(runtime_);
    }
    mutable int compilations=0;
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    const std::shared_ptr<NativeSparkContext> context_;
};
class Hints final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) override { fail(); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) override { fail(); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { fail(); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) override { fail(); }
    void hint_overridden(const c::HintInfo &) override { fail(); }
private:
    [[noreturn]] static void fail() { throw c::UnsupportedAnalysisPath("Coalesce fixture has no hints"); }
};
void configure(const std::shared_ptr<sql::internal::SQLConf> &conf) {
    std::string excluded;
    for(const auto *name:{"OptimizeRand","ReorderAssociativeOperator","EliminateSerialization",
        "UnwrapCastInBinaryComparison","OptimizeCsvJsonExprs","NullPropagation","PushFoldableIntoBranches"}) {
        if(!excluded.empty())excluded+=',';
        excluded+=std::string("org.apache.spark.sql.catalyst.optimizer.")+name;
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules",excluded);
}
struct Case {
    int32_t requested;
    size_t source_files;
    bool project_filter = false, empty = false, row_ranges = false, repeated_file = false;
};
struct Built {
    NativeRDDExecution execution;
    std::weak_ptr<NativeReadSession> session;
    std::weak_ptr<NativePlanningRuntime> runtime;
    std::weak_ptr<const NativeFixedInput> input;
    Case scenario;
    size_t tasks;
    std::vector<fs::path> files;
};
Built compile(const std::vector<fs::path> &files, Case scenario) {
    auto fixed = discover_parquet_table(files);
    auto runtime = std::make_shared<NativePlanningRuntime>();
    auto context = std::make_shared<NativeSparkContext>(native_read_stack_call_site_capture(),
        NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
    auto services = std::make_shared<Services>(runtime, context);
    auto connection = std::make_shared<d::Connection>(runtime->database());
    auto conf = std::make_shared<sql::internal::SQLConf>();
    configure(conf);
    auto session = NativeReadSession::create(connection, make_bound_native_read_catalog(), std::make_shared<Hints>(), conf,
        std::make_shared<sql::ExperimentalMethods>(), services, make_native_read_log_diagnostics(),
        NativeReadCachePolicy::DisabledRegistration, NativeReadSessionOptions{});
    auto splits = std::make_shared<std::atomic<int>>(0);
    const auto provider = make_native_fixed_read_builder({{"fixed", fixed}}, [splits, scenario](p::SourcePartitionDomain domain) {
        ++*splits;
        if (!scenario.row_ranges) return p::fixed_source_domain_partitions(domain);
        check(domain.ranges.size() == 1 && !domain.empty, "row-range fixture requires one actual file occurrence");
        check(domain.ranges[0].row_groups.size() == 5, "row-range fixture requires five actual row-group boundaries");
        std::vector<p::PhysicalSourcePartition> result;
        for (uint32_t i = 0; i < 5; ++i)
            result.push_back({101 + i * 7, {{0, domain.ranges[0].row_groups[i].rows}}});
        p::validate_source_domain_partitions(domain, result);
        return result;
    });
    auto query = test::scan_query_fixture("fixed", fixed);
    test::query_outputs(query, {{"key", test::query_column(query, 1, "key")}, {"value", test::query_column(query, 1, "value")}});
    auto projected = std::dynamic_pointer_cast<const c::Project>(build_catalyst_query(*connection, query, provider));
    check(bool(projected), "fixed query omitted its original Project");
    c::LogicalPlan::Ptr input = projected->child();
    if (scenario.project_filter || scenario.empty) {
        const auto fields = input->output();
        const c::Expression::Ptr predicate = scenario.empty
            ? c::Expression::Ptr(std::make_shared<c::And>(std::make_shared<c::IsNull>(fields[0]), std::make_shared<c::IsNull>(fields[1])))
            : c::Expression::Ptr(std::make_shared<c::IsNotNull>(fields[0]));
        input = std::make_shared<c::Filter>(predicate, input);
        if (scenario.project_filter) input = std::make_shared<c::Project>(c::Project::ProjectList{
            std::make_shared<c::Alias>(fields[1], "duplicate"), std::make_shared<c::Alias>(fields[0], "duplicate")}, input);
    }
    const auto logical = std::make_shared<c::Repartition>(scenario.requested, false, input);
    const auto qe = session->execute_plan(logical);
    const auto wrapper = std::dynamic_pointer_cast<e::SQLExecutionRDD>(qe->to_rdd());
    check(bool(wrapper), "Coalesce omitted actual QueryExecution/SQLExecutionRDD");
    const auto actual = std::dynamic_pointer_cast<NativeCoalescedRDD>(wrapper->sql_rdd);
    check(bool(actual), "default Planner omitted actual CoalescedRDD");
    actual->validate();
    const auto physical = std::dynamic_pointer_cast<const e::CoalesceExec>(actual->region());
    check(physical && physical->num_partitions() == scenario.requested && physical->output_ordering().empty(),
        "Coalesce lost actual requested count or acquired ordering");
    if (scenario.requested == 1)
        check(bool(std::dynamic_pointer_cast<const c::SinglePartition>(physical->output_partitioning())), "count-one Coalesce must retain SinglePartition");
    else {
        const auto partitioning = std::dynamic_pointer_cast<const c::UnknownPartitioning>(physical->output_partitioning());
        check(partitioning && partitioning->num_partitions() == scenario.requested,
            "Coalesce PP must retain requested partitioning count rather than actual RDD count");
    }
    const auto parent = actual->parent();
    const auto parent_parts = parent->partitions();
    const size_t original_count = scenario.row_ranges ? 5 : files.size();
    const size_t tasks = std::min(size_t(scenario.requested), original_count);
    check(parent_parts->size() == original_count && actual->partitions()->size() == tasks && *splits == 1,
        "Coalesce changed/discovered its parent domain or expanded its actual partition count");
    const auto dependencies = actual->dependencies();
    check(dependencies->size() == 1, "Coalesce must own one actual narrow dependency");
    const auto dependency = std::dynamic_pointer_cast<rdd::NarrowDependency<d::DataChunk>>(dependencies->front());
    check(dependency && dependency->rdd() == parent &&
        !std::dynamic_pointer_cast<rdd::OneToOneDependency<d::DataChunk>>(dependencies->front()) &&
        !std::dynamic_pointer_cast<rdd::RangeDependency<d::DataChunk>>(dependencies->front()),
        "Coalesce lost its actual many-parent narrow dependency");
    std::vector<int32_t> coverage;
    for (size_t i = 0; i < tasks; ++i) {
        const auto part = std::dynamic_pointer_cast<const NativeCoalescedRDDPartition>(actual->partitions()->at(i));
        check(part && part->index() == int32_t(i), "Coalesce partition lost actual owner/index");
        const size_t begin = i * original_count / tasks, end = (i + 1) * original_count / tasks;
        std::vector<int32_t> expected;
        for (size_t j = begin; j < end; ++j) expected.push_back(int32_t(j));
        check(part->parent_indices() == expected && dependency->get_parents(int32_t(i)) == expected &&
            part->parent_partitions().size() == expected.size(), "Coalesce changed original no-locality grouping");
        for (size_t j = 0; j < expected.size(); ++j)
            check(part->parent_partitions()[j] == parent_parts->at(size_t(expected[j])), "Coalesce replaced actual parent Partition identity");
        coverage.insert(coverage.end(), expected.begin(), expected.end());
    }
    check(coverage.size() == original_count, "Coalesce omitted or duplicated actual parent partitions");
    for (size_t i = 0; i < coverage.size(); ++i) check(coverage[i] == int32_t(i), "Coalesce parent coverage is not exact");
    auto leaf = parent;
    while (const auto narrow = std::dynamic_pointer_cast<NativeNarrowRDD>(leaf)) leaf = narrow->parent();
    const auto source = std::dynamic_pointer_cast<NativeDataSourceRDD>(leaf);
    check(bool(source), "Coalesce parent escaped its actual Source/PF family");
    const auto fields = actual->region()->output(), child_fields = parent->region()->output();
    check(fields.size() == 2 && fields.size() == child_fields.size(), "Coalesce changed actual output width");
    for (size_t i = 0; i < fields.size(); ++i)
        check(fields[i]->fast_equals(*child_fields[i]), "Coalesce changed actual output attributes");
    Schema storage{{101, "published_first", encode_duckdb_storage_type(fields[0]->data_type()), true},
        {109, "published_second", encode_duckdb_storage_type(fields[1]->data_type()), true}};
    auto execution = lower_native_rdd_execution(wrapper, {p::PlanId(280), 0}, p::SessionId(281), storage);
    check(execution.query.validation && validate_plan(execution.query).size() == 1 && execution.query.stages.size() == 1 &&
        execution.query.stages[0].tasks.size() == tasks && execution.query.stages[0].exchanges.empty(),
        "narrow Coalesce acquired a Shuffle/materialization instead of grouped source Tasks");
    check(*splits == 1 && execution.output_expr_ids.size() == fields.size() && execution.public_schema.fields.size() == fields.size(),
        "Coalesce EP rediscovered sources or lost public output");
    for (size_t i = 0; i < fields.size(); ++i)
        check(execution.output_expr_ids[i] == fields[i]->expr_id() && execution.public_schema.fields[i].name == fields[i]->name(),
            "Coalesce changed public output identity/name");
    return {std::move(execution), session, runtime, source->input(), scenario, tasks, files};
}
void run(const Directory &directory) {
    DuckDBExecutor oracle((directory.path / "oracle").string());
    std::vector<fs::path> files;
    for (int i = 0; i < 5; ++i) {
        const auto file = directory.path / ("part-" + std::to_string(i) + ".parquet");
        oracle.query("COPY (SELECT * FROM (VALUES (NULL::BIGINT," + std::to_string(i + 10) + "::BIGINT),(" +
            std::to_string(i) + ",NULL),(2,20),(2,20))t(key,value)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
        files.push_back(file);
    }
    const auto ranged = directory.path / "ranged.parquet";
    oracle.query("COPY (SELECT i%3 AS key,CASE WHEN i%4=0 THEN NULL ELSE i*10 END AS value FROM range(10240)t(i)) TO " +
        sql_string(ranged.string()) + " (FORMAT PARQUET, ROW_GROUP_SIZE 2048)");
    const std::vector<Case> cases{{2,5}, {1,5}, {5,2}, {2,5,true}, {1,5,false,true},
        {2,1,true,false,true}, {3,5,true,false,false,true}};
    std::vector<Built> plans;
    for (const auto &scenario : cases) {
        auto selected = scenario.row_ranges ? std::vector<fs::path>{ranged} : std::vector<fs::path>(files.begin(), files.begin() + scenario.source_files);
        if (scenario.repeated_file) selected.back() = selected.front();
        plans.push_back(compile(selected, scenario));
    }
    for (const auto &built : plans)
        check(built.session.expired() && built.runtime.expired() && built.input.expired(), "Coalesce EP retained Session/runtime/fixed input owners");
    WorkerServer first({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-a"); first.start();
    WorkerServer second({"127.0.0.1",0}, "127.0.0.1", directory.path / "worker-b"); second.start();
    for (size_t iteration = 0; iteration < plans.size() + 1; ++iteration) {
        const auto &built = plans[iteration % plans.size()];
        std::string locations;
        for (const auto &file : built.files) { if (!locations.empty()) locations += ','; locations += sql_string(file.string()); }
        const auto &scenario = built.scenario;
        const auto expected = std::string("SELECT ") + (scenario.project_filter ? "value AS x,key AS y" : "key AS x,value AS y") +
            " FROM read_parquet([" + locations + "])" + (scenario.empty ? " WHERE key IS NULL AND value IS NULL" : scenario.project_filter ? " WHERE key IS NOT NULL" : "");
        test::RegisteredCoordinator coordinator(directory.path / ("run-" + std::to_string(iteration)), {first.endpoint(), second.endpoint()});
        const auto result = coordinator.execute(built.execution.query);
        const auto actual = "SELECT published_first AS x,published_second AS y FROM read_parquet(" + sql_string(result.string()) + ")";
        check(oracle.query("WITH e AS (" + expected + "),a AS (" + actual + ") SELECT * FROM ((SELECT * FROM e EXCEPT ALL SELECT * FROM a) "
            "UNION ALL (SELECT * FROM a EXCEPT ALL SELECT * FROM e))").rows == 0, "actual Coalesce bag differs from independent DuckDB oracle");
        std::set<uint32_t> selected; size_t attempts = 0;
        for (const auto &attempt : coordinator.attempts()) if (attempt.state == "selected") {
            ++attempts; check(attempt.identity.stage_id == built.execution.query.result_stage, "Coalesce selected an unexpected intermediate Stage");
            selected.insert(attempt.identity.task_id);
        }
        check(selected.size() == built.tasks && attempts == built.tasks, "Coalesce lost/duplicated the actual grouped Task domain");
        for (const auto &task : built.execution.query.stages[0].tasks)
            check(selected.count(task.id) == 1, "Coalesce selected wrong actual grouped Task identity");
        std::cout << "COALESCE source=" << (scenario.row_ranges ? 5 : built.files.size()) << " requested=" << scenario.requested <<
            " selected=" << attempts << " ranges=" << scenario.row_ranges << " repeated=" << scenario.repeated_file << '\n';
    }
}
}
int main() {
    try {
        install_native_planning_sql_conf_runtime(internal::config::SystemProvider([](const std::string &key) {
            return internal::config::EnvProvider{}.get(key);
        }));
        auto root = util::ThreadContext::bind_root(); Directory directory; run(directory); directory.success = true;
        std::cout << "Actual Coalesce default Session/two-Worker grouped source domains and replay passed\n"; return 0;
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
