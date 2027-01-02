#include "gtest_runner.hpp"
#include "lemo/cli/query_write_preparation.hpp"
#include <type_traits>
namespace lemo { class CatalogClient; class CatalogStore; class NativePlanningRuntime; }
template<class T, class = void> struct Complete : std::false_type {};
template<class T> struct Complete<T, std::void_t<decltype(sizeof(T))>> : std::true_type {};
static_assert(!Complete<lemo::CatalogClient>::value && !Complete<lemo::CatalogStore>::value &&
    !Complete<lemo::NativePlanningRuntime>::value, "write preparation must hide its implementation collaborators");
#include "lemo/cli/query_preparation.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/query/query_result.hpp"
#include "lemo/query/write_execution.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/plan/statement.hpp"
#include "description_rpc_fixture.hpp"
#include "../../../../tests/native_query_fixture.hpp"
#include "../../../../tests/native_task_plan_fixture.hpp"
#include "lemo/query/native_job.hpp"
#include <atomic>
#include <condition_variable>
#include <future>
#include <mutex>
#include <iostream>
#include <vector>
namespace {
using namespace lemo;
void check(bool ok, const char *message) { if (!ok) throw std::runtime_error(message); }
ScopedQueryCompiler unused_compiler() {
    FixedSourceResolver resolver({}, {}, {}, {}, false, [](const std::string &) { return std::optional<std::string>{}; });
    return ScopedQueryCompiler({}, {}, [](const std::string &) { return std::optional<std::string>{}; }, {}, {},
        FixedQuerySources(resolver, [](const std::string &) {}, false, false),
        {JoinStrategy::Auto, {}, true, 1024, 1000, true, false, false, false, true, true, true});
}
QueryWritePreparer prepare(QueryWritePreparer::Authorize authorize) {
    return QueryWritePreparer(unused_compiler(), {}, std::move(authorize), {}, false,
        [](const std::string &) -> MetadataTable { throw std::runtime_error("unexpected target resolution"); });
}
class NoJobs final : public PlanningJobExecutor {
public:
    DeliveredQueryResult run_job(CompiledQuery) override { throw std::logic_error("unexpected preparation Job"); }
};
void cancellation_and_authorization() {
    NoJobs jobs;
    int authorized = 0;
    auto value = prepare([&](const std::string &) { ++authorized; });
    bool cancelled = false;
    try { value(StatementPlan{}, 1, "reader", "op", false, [] { throw Cancelled(); }, jobs); }
    catch (const Cancelled &) { cancelled = true; }
    check(cancelled && authorized == 0, "write cancellation must precede authorization and validation");
    struct Failure { std::shared_ptr<const int> identity; };
    auto identity = std::make_shared<const int>(9);
    auto denied = prepare([identity](const std::string &) { throw Failure{identity}; });
    bool preserved = false;
    try { denied(StatementPlan{}, 1, "reader", "op", false, {}, jobs); }
    catch (const Failure &failure) { preserved = failure.identity == identity; }
    check(preserved, "write authorization must preserve original failure identity");
}
void target_description_cancellation() {
    using namespace std::chrono_literals;
    struct InputCompilationReached {};
    NoJobs jobs;
    auto runtime = std::make_shared<NativePlanningRuntime>();
    for (const auto method : {test::DescriptionPeer::Method::Catalog, test::DescriptionPeer::Method::Version}) {
        test::DescriptionPeer peer(method);
        unsigned input_compilations = 0;
        FixedSourceResolver resolver({}, {}, {}, {}, false,
            [](const std::string &) { return std::optional<std::string>{}; });
        ScopedQueryCompiler compiler({}, {}, [](const std::string &) { return std::optional<std::string>{}; }, {}, {},
            FixedQuerySources(resolver, [&](const std::string &) { ++input_compilations; throw InputCompilationReached{}; }, false, false),
            {JoinStrategy::Auto, {}, true, 1024, 1000, true, true, true, false, true, true, true});
        QueryWritePreparer preparer(compiler, runtime, [](const std::string &) {},
            peer.endpoint, true, [](const std::string &) {
                return MetadataTable{"catalog", "ns", "target"};
            });
        TableDefinition table({}, peer.schema);
        table.snapshot = SourceSnapshot{"fixed-table", 7, "file:///fixed.metadata.json", 11};
        StatementPlan statement;
        statement.query = test::scan_query_fixture("input", table);
        statement.insert_target = source_binding("target", table);
        CancellationSource cancellation;
        const auto context = CancellationContext{}.with(cancellation.token());
        auto future = std::async(std::launch::async, [&] {
            try { (void)preparer(statement, 1, "writer", "operation", false, context, jobs); }
            catch (const Cancelled &) { return true; }
            return false;
        });
        test::OpenDescription release{peer};
        peer.await(); cancellation.cancel();
        check(future.wait_for(5s) == std::future_status::ready && future.get(), "write target Describe did not cancel");
        check(peer.held() && input_compilations == 0, "cancelled target entered input compilation or required server exit");
        check(peer.catalogs == 1 && peer.versions == (method == test::DescriptionPeer::Method::Catalog ? 0u : 1u),
            "cancelled target continued metadata preparation");
        MetadataClient client(peer.endpoint);
        check(client.describe_catalog_v2("independent").catalog.managed, "target cancellation affected independent catalog read");
        const auto catalogs = peer.catalogs.load(), versions = peer.versions.load();
        bool rejected = false;
        try { (void)preparer(statement, 1, "writer", "operation", false, context, jobs); }
        catch (const Cancelled &) { rejected = true; }
        check(rejected && catalogs == peer.catalogs && versions == peer.versions, "pre-cancelled target started RPC");
        peer.open();
        bool compiled = false;
        try { (void)preparer(statement, 1, "writer", "operation", false, {}, jobs); }
        catch (const InputCompilationReached &) { compiled = true; }
        check(compiled && input_compilations == 1 && !peer.wrong_identity,
            "normal target descriptions did not reach input compilation with fixed identity");
    }
}
void receipt_lookup_cancellation() {
    using namespace std::chrono_literals;
    class ReceiptPeer final : public wire::Metadata::Service {
        std::mutex mutex_;std::condition_variable changed_;
        bool entered_=false,opened_=false,exited_=false;
        std::unique_ptr<grpc::Server> server_;
    public:
        Endpoint endpoint;std::atomic<unsigned> calls{0};std::atomic<bool> wrong_identity{false};
        std::string state="committed";bool conflict=false;
        void set_state(const std::string &value){std::lock_guard<std::mutex> lock(mutex_);state=value;}
        void set_conflict(){std::lock_guard<std::mutex> lock(mutex_);conflict=true;}
        ReceiptPeer() {
            grpc::ServerBuilder builder;int port=0;
            builder.AddListeningPort("127.0.0.1:0",grpc::InsecureServerCredentials(),&port);builder.RegisterService(this);
            server_=builder.BuildAndStart();check(bool(server_) && port,"receipt peer failed to listen");
            endpoint={"127.0.0.1",static_cast<uint16_t>(port)};
        }
        ~ReceiptPeer(){open();server_->Shutdown();server_->Wait();}
        void open(){std::lock_guard<std::mutex> lock(mutex_);opened_=true;changed_.notify_all();}
        void await(){std::unique_lock<std::mutex> lock(mutex_);
            check(changed_.wait_for(lock,5s,[&]{return entered_;}),"receipt RPC did not enter");}
        bool held(){std::lock_guard<std::mutex> lock(mutex_);return entered_ && !opened_ && !exited_;}
        grpc::Status LookupWriteReceipt(grpc::ServerContext *,const wire::WriteReceiptRequest *request,
            wire::WriteReceiptResponse *response) override {
            ++calls;
            if(!request->principal().empty() || (request->operation()!="original-operation" && request->operation()!="independent"))
                wrong_identity=true;
            if(request->operation()=="original-operation") {
                std::unique_lock<std::mutex> lock(mutex_);entered_=true;changed_.notify_all();
                changed_.wait(lock,[&]{return opened_;});exited_=true;
            }
            std::lock_guard<std::mutex> reply_lock(mutex_);
            if(conflict){response->mutable_error()->set_sqlstate("40001");response->mutable_error()->set_message("fixture conflict");return grpc::Status::OK;}
            response->set_state(state);
            if(state=="committed") {
                auto *receipt=response->mutable_receipt();receipt->set_operation(request->operation());
                receipt->set_table_id("fixed-table");receipt->set_metadata("file:///fixed.metadata.json");
                receipt->set_revision(7);receipt->set_rows(42);
            }
            return grpc::Status::OK;
        }
    } peer;
    unsigned authorized=0;
    QueryWriteReceiptLookup lookup([&](const std::string &principal){check(principal=="reader","receipt principal changed");++authorized;},
        peer.endpoint,true);
    CancellationSource stop;
    auto pending=std::async(std::launch::async,[&] {
        try {(void)lookup("original-operation","reader",CancellationContext{}.with(stop.token()));}
        catch(const Cancelled &) {return true;}
        return false;
    });
    struct Open {ReceiptPeer &peer;~Open(){peer.open();}} release{peer};
    peer.await();stop.cancel();
    check(pending.wait_for(3s)==std::future_status::ready && pending.get(),"receipt RPC did not cancel before its original deadline");
    check(peer.held(),"receipt cancellation required remote completion");
    const auto count=peer.calls.load(),auth=authorized;bool rejected=false;
    try {(void)lookup("original-operation","reader",CancellationContext{}.with(stop.token()));}
    catch(const Cancelled &) {rejected=true;}
    check(rejected && peer.calls==count && authorized==auth,"pre-cancelled receipt authorized or dispatched");
    wire::WriteReceiptResponse result;
    check(result.ParseFromString(lookup("independent","reader")) && result.state()=="committed" &&
        result.receipt().operation()=="independent","cancel affected independent receipt lookup");
    peer.open();
    check(result.ParseFromString(lookup("original-operation","reader")) && result.state()=="committed" &&
        result.receipt().operation()=="original-operation" && result.receipt().table_id()=="fixed-table" &&
        result.receipt().revision()==7 && result.receipt().rows()==42 && !peer.wrong_identity,
        "cancel changed original operation or durable receipt outcome");
    // Requests below run serially; the fixture changes replies only between calls.
    for(const auto &state:{"unknown","preparing","ready","committing","aborted"}) {
        peer.set_state(state);
        check(result.ParseFromString(lookup("independent","reader")) && result.state()==state && !result.has_receipt(),
            "read-only receipt lookup changed intermediate/unknown state");
    }
    peer.set_conflict();
    check(result.ParseFromString(lookup("independent","reader")) && result.error().sqlstate()=="40001" &&
        result.error().message()=="fixture conflict","receipt lookup changed structured metadata error");
    const auto before=peer.calls.load();bool denied=false;
    QueryWriteReceiptLookup forbidden([](const std::string &){throw ClusterQueryError("42501","denied");},peer.endpoint,true);
    try {(void)forbidden("original-operation","reader");}
    catch(const ClusterQueryError &error) {denied=error.sqlstate=="42501";}
    check(denied && peer.calls==before,"denied receipt lookup contacted metadata");
}
void copied_receipt_callbacks() {
    struct Denied {};
    struct Authorize {
        std::shared_ptr<std::vector<int>> calls;
        int count = 0;
        void operator()(const std::string &) { calls->push_back(++count); throw Denied{}; }
    };
    auto calls = std::make_shared<std::vector<int>>();
    QueryWriteReceiptLookup first(Authorize{calls}, {}, false);
    auto second = first;
    for (const auto *lookup : {&first, &second}) {
        bool denied = false;
        try { (*lookup)("op", "reader"); } catch (const Denied &) { denied = true; }
        check(denied, "receipt authorization must precede metadata availability checks");
    }
    check(*calls == std::vector<int>({1, 1}), "copied receipt callbacks must have independent state");
}
void schema_rejects_before_dispatch() {
    int authorized = 0;
    QuerySchemaControl value([&](const std::string &) { ++authorized; },
        [](const std::string &) { return MetadataTable{}; },
        [](const std::string &) { return std::optional<std::string>{}; }, {}, false);
    bool malformed = false;
    try { value(std::string(1, char(0xff))); } catch (const std::invalid_argument &) { malformed = true; }
    check(malformed && authorized == 0, "DDL parsing must precede authorization");
    bool unavailable = false;
    try { value(""); } catch (const ClusterQueryError &error) { unavailable = error.sqlstate == "0A000"; }
    check(unavailable && authorized == 1, "DDL authorization must precede metadata availability checks");
}
}

TEST(QueryWritePreparation, TableOutputBindingPreservesNativePayloadAndFreezesWriteAction) {
    PlanStage stage;
    stage.id = 1;
    stage.native_fragment = test::native_dependency_fragment(1);
    PlanTask task;
    task.id = 0;
    PlanInput empty;
    empty.empty = true;
    task.inputs = {empty};
    task.input_ports = {{stage.native_fragment->sources.front().port, {0}, PartitionReadKind::Source, 0}};
    task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
    stage.tasks = {task};
    ExecutionPlan plan;
    plan.result_stage = 1;
    plan.partition_count = 1;
    plan.stages = {stage};
    CompiledQuery query(plan);
    PlanValidationReuse reuse;
    validate_plan_reusing(query, {}, query.validation, reuse);
    const auto proof = query.validation;
    auto job = std::make_shared<NativeJobCompilation>();
    job->definition = proof;
    query.native_job = job;
    const auto payload = encode_native_task_fragment(*stage.native_fragment);
    auto target = logical_scalar_schema(stage.native_fragment->output_schema);
    target.front().name = "renamed_target";
    target.front().id = 777;
    const auto *tasks = query.stages.front().tasks.data();
    const auto *ports = query.stages.front().tasks.front().output_ports.data();
    TableOutput output{0, target};
    output.destination = "/warehouse/table/data/write-operation";
    auto wrong_port = output;
    wrong_port.port = 9;
    EXPECT_THROW(bind_table_write_output(query, wrong_port), std::invalid_argument);
    EXPECT_EQ(query.native_job, job);
    EXPECT_EQ(query.validation, proof);
    EXPECT_FALSE(query.stages.front().table_output);
    auto wrong_type = output;
    wrong_type.schema.front().type = {LogicalTypeId::Varchar};
    EXPECT_THROW(bind_table_write_output(query, wrong_type), std::invalid_argument);
    EXPECT_EQ(query.native_job, job);
    EXPECT_EQ(query.validation, proof);
    EXPECT_FALSE(query.stages.front().table_output);
    // Fail inside validation of the managed action, after the read and
    // target types have both been accepted. The same query must be reusable.
    auto wrong_destination = output;
    wrong_destination.destination = "relative/operation";
    EXPECT_THROW(bind_table_write_output(query, wrong_destination), std::invalid_argument);
    EXPECT_FALSE(query.stages.front().table_output);
    EXPECT_EQ(query.native_job, job);
    EXPECT_EQ(query.validation, proof);
    EXPECT_TRUE(execution_plan_matches_validation(query, proof));
    EXPECT_EQ(query.stages.front().tasks.data(), tasks);
    EXPECT_EQ(query.stages.front().tasks.front().output_ports.data(), ports);

    bind_table_write_output(query, output);
    ASSERT_TRUE(query.stages.front().table_output);
    EXPECT_EQ(query.stages.front().table_output->destination, output.destination);
    EXPECT_EQ(query.stages.front().tasks.data(), tasks);
    EXPECT_EQ(query.stages.front().tasks.front().output_ports.data(), ports);
    EXPECT_EQ(query.stages.front().table_output->schema, target);
    EXPECT_EQ(encode_native_task_fragment(*query.stages.front().native_fragment), payload);
    ASSERT_TRUE(query.native_job);
    EXPECT_NE(query.native_job, job);
    EXPECT_EQ(query.native_job->action, NativeJobCompilation::Action::TableWrite);
    EXPECT_EQ(job->action, NativeJobCompilation::Action::Result);
    EXPECT_EQ(job->definition, proof);
    EXPECT_EQ(query.native_job->definition, query.validation);
    EXPECT_TRUE(execution_plan_matches_validation(query, query.validation));
    EXPECT_FALSE(query.preparation);
    EXPECT_FALSE(query.adaptive);
    EXPECT_THROW(bind_table_write_output(query, output), std::invalid_argument);
    EXPECT_EQ(query.native_job->action, NativeJobCompilation::Action::TableWrite);
}

TEST(QueryWritePreparation, StaleReadCannotAuthorizeTheWriter) {
    CompiledQuery query(test::native_shuffle_tasks({"a", "b"}, 2));
    PlanValidationReuse reuse;
    validate_plan_reusing(query, {}, query.validation, reuse);
    const auto original = query.validation;
    auto job = std::make_shared<NativeJobCompilation>();
    job->definition = original;
    query.native_job = job;
    TableOutput output{0, logical_scalar_schema(query.stages.back().native_fragment->output_schema)};
    auto &input = query.stages.front().tasks.front().inputs.front();
    input.uri = "file:///different-input.parquet";
    EXPECT_THROW(bind_table_write_output(query, output), std::invalid_argument);
    EXPECT_FALSE(query.stages.back().table_output);
    EXPECT_EQ(query.native_job, job);
    EXPECT_EQ(query.validation, original);

    // An unbound graph still needs validation. A stale hint cannot rescue
    // a missing producer, or conceal a valid but changed scan.
    query.native_job.reset();
    auto &tasks = query.stages.front().tasks;
    const auto last = tasks.back();
    tasks.pop_back();
    EXPECT_THROW(bind_table_write_output(query, output), std::invalid_argument);
    EXPECT_FALSE(query.stages.back().table_output);
    EXPECT_EQ(query.validation, original);
    tasks.push_back(last);
    bind_table_write_output(query, output);
    EXPECT_TRUE(execution_plan_matches_validation(query, query.validation));
    EXPECT_NE(validated_task_base(*query.validation, 0, 0), nullptr);
    EXPECT_EQ(query.stages.front().tasks.front().inputs.front().uri, "file:///different-input.parquet");
}

TEST(QueryWritePreparation, WriterReusesCheckedComputationsAndPreservesReadBindings) {
    CompiledQuery query(test::native_shuffle_tasks({"a", "b"}, 3));
    PlanValidationReuse reuse;
    validate_plan_reusing(query, {}, query.validation, reuse);
    auto job = std::make_shared<NativeJobCompilation>();
    job->definition = query.validation;
    query.native_job = job;
    const auto scan = validated_task_base(*job->definition, 0, 0);
    const auto reader = validated_task_base(*job->definition, 1, 0);
    auto &result = query.stages.back();
    result.checked_computations.clear();
    TableOutput output{0, logical_scalar_schema(result.native_fragment->output_schema)};
    output.destination = "/warehouse/table/data/append";
    bind_table_write_output(query, output);

    EXPECT_EQ(validated_task_base(*query.validation, 0, 0), scan);
    const auto writer = validated_task_base(*query.validation, 1, 0);
    ASSERT_NE(writer, reader);
    EXPECT_EQ(writer->computation(), reader->computation());
    EXPECT_EQ(job->action, NativeJobCompilation::Action::Result);
    // The old read proof must never mask a changed computation when
    // validating a new table action on the same Stage and variant.
    auto changed = static_cast<const ExecutionPlan &>(query);
    changed.stages.back().native_fragment->payload.clear();
    std::shared_ptr<const ExecutionPlanValidation> rejected;
    EXPECT_THROW(validate_plan_reusing(changed, job->definition, rejected, reuse), std::runtime_error);
    EXPECT_FALSE(rejected);
    ASSERT_EQ(query.stages.back().tasks.size(), 3u);
    for (const auto &task : query.stages.back().tasks) {
        const TaskIdentity id{"write", 1, task.id, 0};
        const auto read = reader->bind_without_inputs(task, id, "/read");
        const auto write = writer->bind_without_inputs(task, id, "/write");
        EXPECT_FALSE(read.table_output);
        ASSERT_TRUE(write.table_output);
        EXPECT_EQ(write.table_output->destination, output.destination);
        EXPECT_EQ(write.table_output->schema, output.schema);
        EXPECT_EQ(write.computation_base, read.computation_base);
    }
}

TEST(QueryWritePreparation, TargetDescriptionCancellation) {
    target_description_cancellation();
}

TEST(QueryWritePreparation, CancellationAndAuthorization) {
    cancellation_and_authorization();
}

TEST(QueryWritePreparation, ReceiptLookupCancellation) {
    receipt_lookup_cancellation();
}

TEST(QueryWritePreparation, CopiedReceiptCallbacks) {
    copied_receipt_callbacks();
}

TEST(QueryWritePreparation, SchemaRejectsBeforeDispatch) {
    schema_rejects_before_dispatch();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
