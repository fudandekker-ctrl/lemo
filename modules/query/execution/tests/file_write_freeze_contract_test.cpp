#include "gtest_runner.hpp"
#include "completed_native_fixture.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include "lemo/execution/datasources/file_format_writer.hpp"
#include "lemo/execution/datasources/file_format.hpp"
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/execution/datasources/write_files.hpp"
#include "lemo/execution/empty_relation_exec.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/rdd/rdd.hpp"
#include "lemo/execution/sql_execution.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include <algorithm>
#include <thread>

namespace {
namespace e = lemo::execution;
namespace c = lemo::catalyst;
namespace ds = e::datasources;
template<class T, class... Args> auto make(Args &&...args) {
    auto access = e::CurrentAccess::get();
    return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
class Factory final : public ds::OutputWriterFactory {
    struct GCArgs {};
    friend struct c::NodeFactory<Factory>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Factory(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : OutputWriterFactory(access) {}
    std::string format_name() const override { return "test-format"; }
};
class Committer : public ds::FileCommitProtocol {
protected:
    struct GCArgs {};
    friend struct c::NodeFactory<Committer>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Committer(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : FileCommitProtocol(access) {}
    void setup_job(e::QueryExecutionSession::Ptr, const ds::FileWriteJobContext &) const override {
        throw std::logic_error("freeze must not set up a job");
    }
    void commit_job(e::QueryExecutionSession::Ptr, const ds::FileWriteJobContext &,
            const std::vector<ds::TaskCommitMessage> &) const override {
        throw std::logic_error("freeze must not publish a job");
    }
    void abort_job(e::QueryExecutionSession::Ptr, const ds::FileWriteJobContext &) const override {
        throw std::logic_error("freeze must not abort a job");
    }
};
ds::FileWriteTaskHost &no_task_host(lemo::TaskContext &) {
    throw std::logic_error("freeze must not acquire a Task host");
}
c::PlanSchema schema(const ds::WriteJobDescription::Attributes &attributes) {
    c::PlanSchema result;
    for (const auto &attribute : attributes) result.fields.push_back({attribute->name(), attribute->data_type(),
        attribute->nullable(), attribute->metadata(), attribute->type_annotations()});
    return result;
}
class Runtime : public ds::FileFormatWriterRuntime {
protected:
    struct GCArgs { int mutation; };
    friend struct c::NodeFactory<Runtime>;
    static GCArgs prepare(e::PlanningOwnerAccess &, int mutation = -1) { return {mutation}; }
public:
    Runtime(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : FileFormatWriterRuntime(access), mutation_(args.mutation) {}
    void require_synchronous_driver_scope(e::QueryExecutionSession::Ptr) const override { unexpected(); }
    void prepare_job(e::QueryExecutionSession::Ptr, ds::FileWriteJobContext &, const std::string &) const override { unexpected(); }
    e::SparkPlan::Ptr materialize_adaptive_plan(e::PlanningBorrow<const e::adaptive::AdaptiveSparkPlanExec>) const override { unexpected(); }
    std::string create_job_tracker_id() const override { unexpected(); }
    std::string create_write_uuid() const override { unexpected(); }
    int64_t max_records_per_file(e::QueryExecutionSession::Ptr) const override { unexpected(); }
    Attributes cleanup_file_source_metadata(const Attributes &) const override { unexpected(); }
    ds::FileBucketExpressionFactory::Ptr bucket_expression_factory() const override { unexpected(); }
    ds::NativeWriteJobDescription freeze_description(ds::WriteJobDescription::Ptr description,
            ds::FileCommitProtocol::Ptr) const override {
        ds::NativeWriteJobDescription result;
        result.uuid = description->uuid(); result.path = description->path();
        result.time_zone_id = description->time_zone_id(); result.format = description->output_writer_factory()->format_name();
        result.max_records_per_file = description->max_records_per_file(); result.job = description->job();
        result.all_schema = schema(description->all_columns());
        result.data_schema = schema(description->data_columns());
        result.partition_schema = schema(description->partition_columns());
        const auto all = description->all_columns();
        for (const auto &attribute : all) result.all_column_ids.push_back(attribute->expr_id());
        const auto ordinals = [&](const Attributes &selected) {
            std::vector<size_t> positions;
            for (const auto &attribute : selected) {
                for (size_t i = 0; i < all.size(); ++i)
                    if (all[i]->expr_id() == attribute->expr_id()) { positions.push_back(i); break; }
            }
            return positions;
        };
        result.data_ordinals = ordinals(description->data_columns());
        result.partition_ordinals = ordinals(description->partition_columns());
        result.custom_partition_locations = description->custom_partition_locations();
        // prepare_task must replace provider statistics with the original
        // managed tracker freezes, including an empty tracker list.
        result.stats.push_back({"", e::metric::SQLMetricMapLease::acquire({}), {}});
        if (mutation_ == 0) result.uuid = "other";
        if (mutation_ == 1) result.path = "other";
        if (mutation_ == 2) result.time_zone_id = "other";
        if (mutation_ == 3) ++result.max_records_per_file;
        if (mutation_ == 4) result.format = "other";
        if (mutation_ == 5) result.job.configuration["new"] = "setting";
        if (mutation_ == 6) result.all_schema.fields[0].nullable = false;
        if (mutation_ == 7) result.data_schema.fields[0].name = "other";
        if (mutation_ == 8) result.partition_schema.fields = result.all_schema.fields;
        if (mutation_ == 9) result.all_column_ids[0].process_id[0] ^= uint8_t(1);
        if (mutation_ == 10) result.custom_partition_locations.clear();
        if (mutation_ == 11) result.bucketed = true;
        if (mutation_ == 12) result.hive_compatible_bucket_names = true;
        if (mutation_ == 13) result.data_ordinals.pop_back();
        if (mutation_ == 14) result.data_ordinals = {0, 1}; // Same types, different original identities.
        if (mutation_ == 15) result.partition_ordinals = {0};
        return result;
    }
    std::optional<ds::NativeConcurrentOutputWriterSpec> freeze_concurrent(ds::WriteJobDescription::Ptr,
            const std::optional<ds::ConcurrentOutputWriterSpec> &) const override {
        if (mutation_ == 16) return ds::NativeConcurrentOutputWriterSpec{2, {}};
        return {};
    }
    ds::FileWriteTaskHostLookup task_host_lookup() const override { return no_task_host; }
    void execute_job(e::QueryExecutionSession::Ptr, e::PlanningRDD::Ptr, const ds::NativeWriteTaskRole &,
            bool, const TaskResultHandler &) const override { unexpected(); }
    void execute_write_job(e::QueryExecutionSession::Ptr, const e::SparkPlan::WriteRDDPtr &,
            const WriteMessagesHandler &) const override { unexpected(); }
    const ds::WriteFileStatsSource &driver_file_stats_source() const override { unexpected(); }
    int64_t monotonic_time_ms() const override { unexpected(); }
private:
    [[noreturn]] static void unexpected() { throw std::logic_error("freeze must not execute driver services"); }
    int mutation_;
};
ds::WriteJobDescription::Values values(ds::FileFormatWriterRuntime::Ptr runtime) {
    const auto left = make<c::AttributeReference>("left", duckdb::LogicalType::BIGINT);
    const auto right = make<c::AttributeReference>("right", duckdb::LogicalType::BIGINT);
    ds::WriteJobDescription::Values result;
    result.uuid = "job"; result.path = "output"; result.time_zone_id = "UTC";
    result.max_records_per_file = 17; result.job.configuration = {{"original", "setting"}};
    result.output_writer_factory = make<Factory>(); result.runtime = runtime;
    result.all_columns = {left, right}; result.data_columns = {right, left};
    result.custom_partition_locations = {{{{"p", "1"}}, "custom"}};
    return result;
}
template<class Inspect> void on_owner(Inspect inspect) {
    e::PlanningHeapHost host;
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto root = lemo::util::ThreadContext::bind_root();
        lemo::test::initialize_planner_conf();
        inspect(access);
    });
}

TEST(FileWriteFreezeContract, PreserveOriginalFactsAndAttributeProjectionIdentity) {
    on_owner([](e::PlanningOwnerAccess &access) {
        const auto committer = make<Committer>();
        const auto original = make<ds::WriteJobDescription>(values(make<Runtime>()));
        EXPECT_NO_THROW(ds::FileFormatWriter::prepare_task(access, original, committer, {}, "tracker").validate());
        for (int mutation = 0; mutation != 17; ++mutation) {
            const auto changed = make<ds::WriteJobDescription>(values(make<Runtime>(mutation)));
            EXPECT_THROW(ds::FileFormatWriter::prepare_task(access, changed, committer, {}, "tracker"), std::invalid_argument);
        }
        EXPECT_THROW(ds::FileFormatWriter::prepare_task(access, {}, committer, {}, "tracker"), std::invalid_argument);
        EXPECT_THROW(ds::FileFormatWriter::prepare_task(access, original, {}, {}, "tracker"), std::invalid_argument);
    });
}

TEST(FileWriteFreezeContract, DescriptionRejectsMissingRolesAndBrokenColumnOwnership) {
    on_owner([](e::PlanningOwnerAccess &) {
        const auto runtime = make<Runtime>();
        for (int mutation = 0; mutation != 5; ++mutation) {
            auto input = values(runtime);
            if (mutation == 0) input.output_writer_factory = {};
            if (mutation == 1) input.runtime = {};
            if (mutation == 2) input.all_columns[0] = {};
            if (mutation == 3) input.data_columns.pop_back();
            if (mutation == 4) input.stats_trackers.push_back({});
            EXPECT_THROW(make<ds::WriteJobDescription>(std::move(input)), std::invalid_argument);
        }
    });
}

// These driver hosts provide explicit completed metadata fixtures. They never
// run a Task, select an Attempt, write a file or publish table metadata.
class DriverState final : public e::PlanningHeapObject {
    struct GCArgs { int scenario, failure; };
    friend struct c::NodeFactory<DriverState>;
    static GCArgs prepare(e::PlanningOwnerAccess &, int scenario = 0, int failure = 0) { return {scenario, failure}; }
public:
    DriverState(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), scenario(args.scenario), failure(args.failure) {}
    const int scenario, failure;
    mutable std::vector<std::string> events;
    mutable cppgc::Member<const e::PlanningRDD> expected_rdd;
    mutable int32_t ordinary_partitions = -1;
    mutable bool empty_input = false;
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v); v->Trace(expected_rdd); }
};
class DriverCommitter final : public Committer {
    struct GCArgs { cppgc::Member<const DriverState> state; };
    friend struct c::NodeFactory<DriverCommitter>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const DriverState> state) { return {access.member(state)}; }
public:
    DriverCommitter(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Committer(access, Committer::GCArgs{}), state_(args.state) {}
    void setup_job(e::QueryExecutionSession::Ptr, const ds::FileWriteJobContext &) const override {
        const auto s = state(); s->events.push_back("setup");
        if (s->failure == 2) throw std::runtime_error("setup error");
    }
    void on_task_commit(const ds::TaskCommitMessage &) const override {
        const auto s = state(); s->events.push_back("task");
        if (s->failure == 6) throw std::runtime_error("task hook error");
    }
    void commit_job(e::QueryExecutionSession::Ptr, const ds::FileWriteJobContext &,
            const std::vector<ds::TaskCommitMessage> &messages) const override {
        const auto s = state(); s->events.push_back("commit");
        const size_t expected = s->ordinary_partitions < 0 ? 2 : size_t(std::max(s->ordinary_partitions, 1));
        if (messages.size() != expected) throw std::logic_error("driver did not preserve selected partition results");
        for (size_t i = 0; i < messages.size(); ++i)
            if (messages[i].candidate_reference != "p=" + std::to_string(i + 1))
                throw std::logic_error("driver changed partition-indexed candidate order");
        if (s->failure == 4 || s->failure == 5) throw std::runtime_error("commit error");
    }
    void abort_job(e::QueryExecutionSession::Ptr, const ds::FileWriteJobContext &) const override {
        const auto s = state(); s->events.push_back("abort");
        if (s->failure == 5) throw std::runtime_error("abort error");
    }
    void Trace(cppgc::Visitor *v) const override { Committer::Trace(v); v->Trace(state_); }
private:
    e::PlanningBorrow<const DriverState> state() const { return e::CurrentAccess::get().local(state_); }
    cppgc::Member<const DriverState> state_;
};
class DriverContext final : public lemo::SparkContext {
public:
    int32_t new_rdd_id() override { return next_++; }
    std::shared_ptr<lemo::LocalProperties> get_local_properties() const override {
        auto properties = std::make_shared<lemo::LocalProperties>();
        properties->set_property(e::SQLExecution::EXECUTION_ID_KEY, "1");
        return properties;
    }
protected:
    lemo::util::CallSite capture_call_site() const override { return {"write driver fixture", "write driver fixture"}; }
private:
    int32_t next_ = 0;
};
class Messages final : public lemo::rdd::RDD<lemo::connector::WriterCommitMessage> {
public:
    Messages() : RDD(std::make_shared<DriverContext>(), {}) {}
    IteratorPtr compute(const lemo::rdd::Partition &, lemo::TaskContext &) const override {
        throw std::logic_error("driver metadata fixture must not compute");
    }
protected:
    Partitions get_partitions() const override {
        return {std::make_shared<lemo::rdd::CheckpointRDDPartition>(0),
            std::make_shared<lemo::rdd::CheckpointRDDPartition>(1)};
    }
};
class WritePlan final : public ds::WriteFilesExecBase {
    struct GCArgs { GCBase base; };
    friend struct c::NodeFactory<WritePlan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Ptr child) { return {prepare_base(access, child)}; }
public:
    WritePlan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : WriteFilesExecBase(access, std::move(args.base)) {}
    std::string node_name() const override { return "DriverMetadataWrite"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("write fixture arity");
        return make<WritePlan>(children[0]);
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("write fixture expressions");
        return make<WritePlan>(child());
    }
    bool same_parameters(const e::SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    WriteRDDPtr do_execute_write(const e::WriteFilesSpec &) const override { return std::make_shared<Messages>(); }
};
class DriverSession final : public e::QueryExecutionSession {
    using GCArgs = c::QualifiedNative<c::NativeSQLConfLease>;
    friend struct c::NodeFactory<DriverSession>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return c::qualify_native(c::NativeSQLConfLease::create()); }
public:
    DriverSession(e::PlanningOwnerAccess &access, GCArgs &&conf) noexcept : QueryExecutionSession(access), conf_(std::move(conf)) {}
    struct Scope final : ActiveScope {
        explicit Scope(std::shared_ptr<lemo::sql::internal::SQLConf> conf) : conf(std::move(conf)) {}
        lemo::sql::internal::SQLConf::ExistingScope conf;
    };
    std::unique_ptr<ActiveScope> activate() const override { return std::make_unique<Scope>(conf_.get().get()); }
    std::shared_ptr<const lemo::sql::internal::SQLConf> sql_conf() const override { return conf_.get().get(); }
    std::shared_ptr<lemo::SparkContext> spark_context() const override { return std::make_shared<DriverContext>(); }
    e::PlanningBorrow<const c::Analyzer> analyzer() const override { throw std::logic_error("no driver analysis"); }
    e::PlanningBorrow<const c::Optimizer> optimizer() const override { throw std::logic_error("no driver optimization"); }
    e::PlanningBorrow<const e::SparkPlanner> planner() const override { throw std::logic_error("no driver planning"); }
    LogicalRules plan_normalization_rules() const override { return {}; }
    bool unsupported_operation_check_enabled() const override { return false; }
    void check_for_batch(LogicalPtr) const override { throw std::logic_error("no driver batch analysis"); }
    void analysis_error(e::PlanningBorrow<const e::QueryExecution>, c::PlanningFailure::Ptr) const override {
        throw std::logic_error("no driver analysis error");
    }
private:
    GCArgs conf_;
};
class DriverFormat final : public ds::FileFormat {
    struct GCArgs {};
    friend struct c::NodeFactory<DriverFormat>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    DriverFormat(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : FileFormat(access) {}
    std::optional<c::PlanSchema> infer_schema(e::QueryExecutionSession::Ptr,
            const std::map<std::string, std::string> &, const std::vector<ds::FileFormatFileStatus> &) const override {
        throw std::logic_error("no driver read inference");
    }
    ds::OutputWriterFactory::Ptr prepare_write(e::QueryExecutionSession::Ptr, ds::FileWriteJobContext &,
            const c::CaseInsensitiveStringMap &, const c::PlanSchema &) const override { return make<Factory>(); }
};
class DriverRuntime final : public Runtime {
    struct GCArgs { cppgc::Member<const DriverState> state; };
    friend struct c::NodeFactory<DriverRuntime>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const DriverState> state) { return {access.member(state)}; }
public:
    DriverRuntime(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Runtime(access, Runtime::GCArgs{-1}), state_(args.state) {}
    void require_synchronous_driver_scope(e::QueryExecutionSession::Ptr) const override {
        const auto s = state(); s->events.push_back("scope");
        if (s->failure == 1) throw std::runtime_error("scope error");
    }
    void prepare_job(e::QueryExecutionSession::Ptr, ds::FileWriteJobContext &, const std::string &) const override {
        state()->events.push_back("prepare");
    }
    Attributes cleanup_file_source_metadata(const Attributes &input) const override { return input; }
    std::string create_write_uuid() const override { return "job"; }
    int64_t max_records_per_file(e::QueryExecutionSession::Ptr) const override { return 0; }
    int64_t monotonic_time_ms() const override { return 17; }
    std::string create_job_tracker_id() const override { return "ordinary-driver-tracker"; }
    void execute_job(e::QueryExecutionSession::Ptr, e::PlanningRDD::Ptr rdd, const ds::NativeWriteTaskRole &role,
            bool empty_input, const TaskResultHandler &handler) const override {
        const auto s = state(); s->events.push_back("execute");
        const auto expected = e::CurrentAccess::get().local(s->expected_rdd);
        if (!expected || rdd != expected || rdd->core() != expected->core() ||
                rdd->core()->get_num_partitions() != s->ordinary_partitions)
            throw std::logic_error("ordinary driver replaced its actual input RDD/core");
        s->empty_input = empty_input;
        role.validate(); // The real writer freezes the Task role before handoff.
        const auto result = [](const std::string &uuid, const std::string &partition) {
            ds::ExecutedWriteSummary summary; summary.updated_partitions.insert(partition);
            return std::make_shared<ds::WriteTaskResult>(ds::TaskCommitMessage{uuid, {}, partition, "digest"}, std::move(summary));
        };
        const auto first = result("job", "p=1"), second = result("job", "p=2");
        if (s->scenario == 1) { handler(0, first); handler(0, first); return; }
        if (s->scenario == 2) { handler(2, first); return; }
        if (s->scenario == 3) { handler(0, first); return; }
        if (s->scenario == 4) { handler(0, {}); return; }
        if (s->scenario == 6) { handler(0, result("other", "p=1")); return; }
        if (s->scenario == 7) {
            std::exception_ptr error;
            std::thread foreign([&] { try { handler(0, first); } catch (...) { error = std::current_exception(); } });
            foreign.join();
            if (error) std::rethrow_exception(error);
            throw std::logic_error("foreign ordinary callback unexpectedly accepted");
        }
        if (s->ordinary_partitions > 1) handler(1, second);
        handler(0, first);
    }
    void execute_write_job(e::QueryExecutionSession::Ptr, const e::SparkPlan::WriteRDDPtr &,
            const WriteMessagesHandler &handler) const override {
        const auto s = state(); s->events.push_back("execute");
        if (s->failure == 3) throw std::runtime_error("execute error");
        const auto result = [](const std::string &uuid, const std::string &partition) {
            ds::ExecutedWriteSummary summary; summary.updated_partitions.insert(partition);
            return std::make_shared<ds::WriteTaskResult>(ds::TaskCommitMessage{uuid, {}, partition, "digest"}, std::move(summary));
        };
        const auto first = result("job", "p=1"), second = result("job", "p=2");
        if (s->scenario == 1) { handler(0, {first}); handler(0, {first}); return; }
        if (s->scenario == 2) { handler(2, {first}); return; }
        if (s->scenario == 3) { handler(0, {first}); return; }
        if (s->scenario == 4) { handler(0, {}); return; }
        if (s->scenario == 5) { handler(0, {std::make_shared<lemo::connector::WriterCommitMessage>()}); return; }
        if (s->scenario == 6) { handler(0, {result("other", "p=1")}); return; }
        if (s->scenario == 7) {
            std::exception_ptr error;
            // Fault injection: the callback must refuse before dereferencing
            // any owner-local description on this foreign thread.
            std::thread foreign([&] { try { handler(0, {first}); } catch (...) { error = std::current_exception(); } });
            foreign.join();
            if (error) std::rethrow_exception(error);
            throw std::logic_error("foreign callback unexpectedly accepted");
        }
        handler(1, {second}); handler(0, {first}); // Completion order may differ from partition order.
    }
    void Trace(cppgc::Visitor *v) const override { Runtime::Trace(v); v->Trace(state_); }
private:
    e::PlanningBorrow<const DriverState> state() const { return e::CurrentAccess::get().local(state_); }
    cppgc::Member<const DriverState> state_;
};
// This leaf exposes an actual already-completed native RDD. No input Task
// or native iterator is run by the driver metadata callbacks below.
class OrdinaryPlan final : public e::LeafExecNode {
    struct GCArgs { GCBase base; cppgc::Member<const e::PlanningRDD> rdd; };
    friend struct c::NodeFactory<OrdinaryPlan>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::PlanningRDD::Ptr rdd) {
        return {prepare_base(access), access.member(rdd)};
    }
public:
    OrdinaryPlan(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), rdd_(args.rdd) {}
    Attributes output() const override { return rdd()->region()->output(); }
    std::string node_name() const override { return "OrdinaryWriteMetadataInput"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *v) const override { LeafExecNode::Trace(v); v->Trace(rdd_); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ordinary fixture is a leaf");
        return make<OrdinaryPlan>(rdd());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("ordinary fixture has no expressions");
        return make<OrdinaryPlan>(rdd());
    }
    bool same_parameters(const e::SparkPlan &other) const override {
        return rdd() == static_cast<const OrdinaryPlan &>(other).rdd();
    }
    size_t parameter_hash() const override { return size_t(rdd()->core()->id()); }
    e::PlanningRDD::Ptr do_execute() const override { return rdd(); }
private:
    e::PlanningRDD::Ptr rdd() const { return e::CurrentAccess::get().local(rdd_); }
    cppgc::Member<const e::PlanningRDD> rdd_;
};
std::set<std::string> drive_ordinary(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const DriverState> state, int32_t partitions) {
    namespace fixture = lemo::test::completed;
    duckdb::DuckDB database(nullptr);
    auto connection = lemo::NativePlanningConnection::create(std::make_unique<duckdb::Connection>(database));
    auto rows = lemo::collected_native_plan_result(fixture::native_rows(connection, "SELECT 7::BIGINT AS k WHERE FALSE"));
    auto columns = fixture::attributes(rows);
    auto region = make<e::EmptyRelationExec>(make<c::LocalRelation>(columns));
    auto backend = make<lemo::NativeSparkPlanRDDBackend>(
        lemo::NativePlanningServicesAttachment::from(c::qualify_native(fixture::Services::create())));
    auto rdd = backend->completed_result_rdd(region, rows, partitions);
    state->expected_rdd = access.member(rdd); state->ordinary_partitions = partitions;
    auto plan = make<OrdinaryPlan>(rdd);
    ds::FileFormatOutputSpec output; output.output_path = "fixture-output"; output.output_columns = columns;
    return ds::FileFormatWriter::write(access, make<DriverSession>(), plan, make<DriverFormat>(),
        make<DriverCommitter>(state), output, {}, {}, {}, {}, {{"timeZone", "UTC"}}, make<DriverRuntime>(state), 0);
}
std::set<std::string> drive(e::PlanningOwnerAccess &access, e::PlanningBorrow<const DriverState> state) {
    const auto child = make<e::EmptyRelationExec>(make<c::LocalRelation>(c::LogicalPlan::Attributes{}));
    const auto plan = make<WritePlan>(child);
    ds::FileFormatOutputSpec output; output.output_path = "fixture-output";
    return ds::FileFormatWriter::write(access, make<DriverSession>(), plan, make<DriverFormat>(),
        make<DriverCommitter>(state), output, {}, {}, {}, {}, {{"timeZone", "UTC"}}, make<DriverRuntime>(state), 0);
}
TEST(FileWriteFreezeContract, DriverAcceptsEachPartitionOnceBeforeCommit) {
    on_owner([](e::PlanningOwnerAccess &access) {
        const auto good = make<DriverState>();
        EXPECT_EQ(drive(access, good), (std::set<std::string>{"p=1", "p=2"}));
        EXPECT_EQ(good->events, (std::vector<std::string>{"scope", "prepare", "scope", "setup", "execute", "task", "task", "commit"}));
        for (int scenario = 1; scenario != 8; ++scenario) {
            const auto bad = make<DriverState>(scenario);
            std::string observed;
            try { (void)drive(access, bad); } catch (const std::exception &error) { observed = error.what(); }
            const std::string callback_error = "executeWrite requires one selected commit message per actual partition on its driver owner";
            const std::vector<std::string> errors{callback_error, callback_error,
                "write Job did not return every selected Task result", callback_error,
                "executeWrite returned a different WriterCommitMessage class",
                "selected write message belongs to another Job", callback_error};
            EXPECT_EQ(observed, errors[size_t(scenario - 1)]);
            ASSERT_FALSE(bad->events.empty());
            EXPECT_EQ(bad->events.back(), "abort");
            EXPECT_EQ(std::count(bad->events.begin(), bad->events.end(), "commit"), 0);
            EXPECT_EQ(std::count(bad->events.begin(), bad->events.end(), "abort"), 1);
        }
        EXPECT_FALSE(e::QueryExecutionSession::active_session());
    });
}
TEST(FileWriteFreezeContract, DriverSetupAndFinallyFailuresRetainSourceOrdering) {
    on_owner([](e::PlanningOwnerAccess &access) {
        for (int failure = 1; failure != 7; ++failure) {
            const auto state = make<DriverState>(0, failure);
            std::string observed;
            try { (void)drive(access, state); } catch (const std::runtime_error &error) { observed = error.what(); }
            const std::vector<std::string> errors{"scope error", "setup error", "execute error", "commit error", "abort error", "task hook error"};
            EXPECT_EQ(observed, errors[size_t(failure - 1)]);
            EXPECT_EQ(std::count(state->events.begin(), state->events.end(), "abort"), failure > 2 ? 1 : 0);
            EXPECT_EQ(std::count(state->events.begin(), state->events.end(), "commit"), failure == 4 || failure == 5 ? 1 : 0);
            EXPECT_FALSE(e::QueryExecutionSession::active_session());
        }
    });
}
TEST(FileWriteFreezeContract, OrdinaryDriverKeepsOriginalCoreAndEmptyPartitionPolicy) {
    on_owner([](e::PlanningOwnerAccess &access) {
        for (int32_t partitions : {0, 2}) {
            auto state = make<DriverState>();
            const auto expected = partitions ? std::set<std::string>{"p=1", "p=2"} : std::set<std::string>{"p=1"};
            EXPECT_EQ(drive_ordinary(access, state, partitions), expected);
            EXPECT_EQ(state->empty_input, partitions == 0);
            EXPECT_EQ(std::count(state->events.begin(), state->events.end(), "task"), partitions ? 2 : 1);
            ASSERT_FALSE(state->events.empty()); EXPECT_EQ(state->events.back(), "commit");
            EXPECT_EQ(std::count(state->events.begin(), state->events.end(), "abort"), 0);
        }
    });
}
TEST(FileWriteFreezeContract, OrdinaryDriverRefusesInvalidSelectedCallbacksBeforeCommit) {
    on_owner([](e::PlanningOwnerAccess &access) {
        for (int scenario : {1, 2, 3, 4, 6, 7}) {
            auto state = make<DriverState>(scenario);
            std::string observed;
            try { (void)drive_ordinary(access, state, 2); }
            catch (const std::exception &error) { observed = error.what(); }
            const std::string expected = scenario == 3 ? "write Job did not return every selected Task result" :
                scenario == 6 ? "selected write message belongs to another Job" :
                "write Job requires each selected input partition once on its driver owner";
            EXPECT_EQ(observed, expected);
            EXPECT_EQ(std::count(state->events.begin(), state->events.end(), "commit"), 0);
            EXPECT_EQ(std::count(state->events.begin(), state->events.end(), "abort"), 1);
        }
        EXPECT_FALSE(e::QueryExecutionSession::active_session());
    });
}

} // namespace
