#include "gtest_runner.hpp"
#include "log_capture.hpp"
#include "../src/client_rpc.hpp"
#include "lemo/common/wire_namespace.hpp"
#include <transport.grpc.pb.h>
#include <google/protobuf/message.h>
#include <deque>
#include "../../../../tests/native_resource_fixture.hpp"

namespace lemo::worker_detail {
struct WorkerClientRpcFixture {
    inline static std::function<void(const google::protobuf::Message &, google::protobuf::Message &, transport_detail::RpcClass)> handler;
    inline static unsigned calls = 0;
    inline static bool local_full = false;
    inline static std::deque<std::function<void()>> callbacks;
    static void drain() {
        while (!callbacks.empty()) { auto next = std::move(callbacks.front()); callbacks.pop_front(); next(); }
    }
    template<class Response, class Stub, class Request, class Method>
    static Response call(const Endpoint &, int, const Request &request, Method,
        transport_detail::RpcClass kind = transport_detail::RpcClass::Control,
        const CancellationContext &cancelled = {}, bool = false) {
        cancelled(); ++calls; Response response; handler(request, response, kind); return response;
    }
    template<class Response, class Stub, class Request, class Start, class Done>
    static void async(const Endpoint &, int, Request request, Start, Done done,
        transport_detail::RpcClass kind = transport_detail::RpcClass::Control, const CancellationContext &cancelled = {}) {
        if (local_full) throw WorkerBusy("local admission full");
        Response response; std::exception_ptr error;
        try { cancelled(); ++calls; handler(request, response, kind); } catch (...) { error = std::current_exception(); }
        callbacks.push_back([response = std::move(response), error, done = std::move(done)]() mutable { done(std::move(response), error); });
    }
};
}
#define WorkerClientRpc WorkerClientRpcFixture
#include "../src/client.cpp"
#undef WorkerClientRpc

namespace {
using Rpc = lemo::worker_detail::WorkerClientRpcFixture;
class WorkerClientContract : public testing::Test {
protected:
    lemo::NetworkClient client{{"127.0.0.1", 12345}, 1000};
    lemo::RemoteTask task;
    void SetUp() override {
        Rpc::calls = 0; Rpc::callbacks.clear(); task.spec.identity = {"query", 0, 1, 0}; task.spec.output_directory = "/fixed/output";
        task.spec.native_fragment = lemo::test::resource_fragment_fixture(); task.spec.output_ports = {{0, lemo::OutputLayout::Single, 1, 0, 0}};
    }
    void TearDown() override { Rpc::handler = {}; Rpc::local_full = false; }
    void trace_submission() {
        task.log_context = {"request", 7, "session", "00-1234567890abcdef1234567890abcdef-1234567890abcdef-01"};
    }
    std::shared_ptr<lemo::SubmitCall> registered_call() {
        trace_submission();
        task.registration = "reg";
        auto call = std::make_shared<lemo::SubmitCall>();
        call->original = std::make_shared<const lemo::RemoteTask>(task);
        call->endpoint = {"127.0.0.1", 12345};
        call->incarnation = "inc";
        call->timeout = 1000;
        call->trace_parent = task.log_context.trace_parent;
        call->acquire = [] { return std::make_shared<int>(1); };
        return call;
    }
    static void inventory(google::protobuf::Message &output) {
        lemo::WorkerInventory value; value.worker_id = "worker"; value.duckdb_version = "v2.0.0";
        value.hash_semantics = "duckdb_hash_2_0_0"; value.slots = value.resource_config.slots;
        value.threads = value.resource_config.threads; value.memory_bytes = value.resource_config.memory_bytes; value.resource_revision = 1;
        dynamic_cast<lemo::wire::WorkerInventory &>(output) = lemo::protobuf::to_wire(value);
    }
};
TEST_F(WorkerClientContract, SubmissionAcceptsOnceAndReleasesPermitBeforeCompletion) {
    unsigned sent = 0, held = 0, completed = 0;
    Rpc::handler = [&](const auto &input, auto &output, auto) {
        if (dynamic_cast<lemo::wire::WorkerInventory *>(&output)) { inventory(output); return; }
        const auto &request = dynamic_cast<const lemo::wire::SubmitTaskRequest &>(input);
        EXPECT_EQ(request.incarnation(), "inc");
    EXPECT_EQ(request.task().spec().identity().query_id(), "query");
        EXPECT_EQ(held, 1u); ++sent; dynamic_cast<lemo::wire::Ack &>(output).set_state("accepted");
    };
    auto future = client.submit_async("inc", task, [&] {
        ++held; return std::shared_ptr<void>(new int(1), [&](void *p) { delete static_cast<int *>(p); --held; });
    }, [&] { EXPECT_EQ(held, 0u); ++completed; });
    Rpc::drain();
    EXPECT_EQ(future.get(), 0);
    EXPECT_EQ(sent, 1u);
    EXPECT_EQ(completed, 1u);
    EXPECT_EQ(held, 0u);
}
struct SubmitOutcome { const char *name; int first, second, expected; unsigned sends; };
class WorkerSubmitOutcome : public WorkerClientContract, public testing::WithParamInterface<SubmitOutcome> {};
TEST_P(WorkerSubmitOutcome, PreservesUnknownSendAcrossRetry) {
    trace_submission();
    lemo::test::WorkerLogCapture capture;
    unsigned sends = 0, completed = 0;
    Rpc::handler = [&](const auto &, auto &output, auto) {
        if (dynamic_cast<lemo::wire::WorkerInventory *>(&output)) { inventory(output); return; }
        const int outcome = sends++ == 0 ? GetParam().first : GetParam().second;
        if (outcome == 1) throw lemo::WorkerBusy("busy");
        if (outcome == 2) throw lemo::NetworkError("lost ACK");
        dynamic_cast<lemo::wire::Ack &>(output).set_state("accepted");
    };
    auto result = client.submit_async("inc", task, [] { return std::static_pointer_cast<void>(std::make_shared<int>(1)); }, [&] { ++completed; });
    Rpc::drain();
    EXPECT_EQ(result.get(), GetParam().expected);
    EXPECT_EQ(sends, GetParam().sends);
    const auto log = capture.text();
    if (!GetParam().expected) {
        EXPECT_EQ(log.find("task_submission_admission"), std::string::npos);
    } else {
        EXPECT_NE(log.find(GetParam().expected == 1 ? R"("outcome":"not_admitted")" : R"("outcome":"unknown")"), std::string::npos);
        EXPECT_NE(log.find(GetParam().first == 2 && GetParam().second == 2
            ? R"("reason":"network_error")" : R"("reason":"submit_resource_exhausted")"), std::string::npos);
    }
    EXPECT_EQ(completed, 1u);
}
INSTANTIATE_TEST_SUITE_P(Submission, WorkerSubmitOutcome, testing::Values(
    SubmitOutcome{"BusyBeforeAnyUnknown", 1, 0, 1, 1}, SubmitOutcome{"UnknownThenBusy", 2, 1, 2, 2},
    SubmitOutcome{"UnknownThenAccepted", 2, 0, 0, 2}, SubmitOutcome{"TwoUnknownSends", 2, 2, 2, 2}), [](const auto &info) { return info.param.name; });
TEST_F(WorkerClientContract, TracesLocalRefusalWithOriginalAttemptAndTarget) {
    lemo::test::WorkerLogCapture capture;
    auto call = registered_call();
    call->acquire = [] { return std::shared_ptr<void>{}; };
    auto result = call->reply.promise.get_future();
    call->begin_definition();
    Rpc::drain();
    EXPECT_EQ(result.get(), 1);
    EXPECT_EQ(Rpc::calls, 0u);
    const auto log = capture.text();
    for (const auto *field : {R"("event":"task_submission_admission")", R"("reason":"dispatch_permit")",
             R"("stage_round":7)", R"("attempt_id":0)", R"("query_id":"query")", R"("registration":"reg")",
             R"("worker":"127.0.0.1:12345")", R"("incarnation":"inc")", R"("outcome":"not_admitted")"})
        EXPECT_NE(log.find(field), std::string::npos) << log;
}
TEST_F(WorkerClientContract, ExpiredSubmissionBudgetNeverStartsRpc) {
    lemo::test::WorkerLogCapture capture;
    auto call = registered_call();
    call->definitions = std::make_shared<lemo::TaskDefinitionState>();
    call->expires = std::chrono::steady_clock::now() - std::chrono::seconds(1);
    auto result = call->reply.promise.get_future();
    call->begin_definition();
    Rpc::drain();
    EXPECT_EQ(result.get(), 1);
    EXPECT_EQ(Rpc::calls, 0u);
    EXPECT_NE(capture.text().find(R"("reason":"submit_deadline")"), std::string::npos);
}
TEST_F(WorkerClientContract, LocalRpcPressureIsDistinctFromRemoteBusy) {
    lemo::test::WorkerLogCapture capture;
    auto call = registered_call();
    Rpc::local_full = true;
    auto result = call->reply.promise.get_future();
    call->begin_definition();
    Rpc::drain();
    EXPECT_EQ(result.get(), 1);
    EXPECT_EQ(Rpc::calls, 0u);
    EXPECT_NE(capture.text().find(R"("reason":"local_rpc_busy")"), std::string::npos);
}
TEST_F(WorkerClientContract, InventoryPressurePrecedesTaskSubmission) {
    trace_submission();
    lemo::test::WorkerLogCapture capture;
    Rpc::handler = [](const auto &, auto &output, auto) {
        EXPECT_NE(dynamic_cast<lemo::wire::WorkerInventory *>(&output), nullptr);
        throw lemo::WorkerBusy("inventory pressure");
    };
    unsigned permits = 0;
    auto result = client.submit_async("inc", task, [&] { ++permits; return std::make_shared<int>(1); }, [] {});
    Rpc::drain();
    EXPECT_EQ(result.get(), 1);
    EXPECT_EQ(permits, 0u);
    EXPECT_EQ(Rpc::calls, 1u);
    EXPECT_NE(capture.text().find(R"("reason":"inventory_resource_exhausted")"), std::string::npos);
}

class DefinitionWaitAdmission : public WorkerClientContract, public testing::WithParamInterface<bool> {};
TEST_P(DefinitionWaitAdmission, ReportsWaiterExitWithoutSending) {
    lemo::test::WorkerLogCapture capture;
    task.spec.computation_base = lemo::make_task_computation_base(*task.spec.native_fragment);
    auto call = registered_call();
    auto state = std::make_shared<lemo::TaskDefinitionState>();
    call->definitions = state;
    call->expires = std::chrono::steady_clock::now();
    // Model the in-flight leader. Only the waiting submission runs here.
    const char *reason = nullptr;
    auto descriptor = state->describe(task.spec.computation_base, reason);
    ASSERT_TRUE(descriptor);
    const auto loading = call->endpoint.str() + "|inc|reg|query|0|" + descriptor->id + "|";
    state->entries.try_emplace(loading);
    auto result = call->reply.promise.get_future();
    call->begin_definition();
    auto &waiters = state->entries.at(loading).waiters;
    ASSERT_EQ(waiters.size(), 1u);
    auto waiter = std::move(waiters.front());
    waiters.clear();
    state->remove_pending(loading, waiter);
    waiter.callback(GetParam() ? lemo::TaskDefinitionState::expired : lemo::TaskDefinitionState::cancelled);
    EXPECT_EQ(result.get(), 1);
    EXPECT_EQ(Rpc::calls, 0u);
    EXPECT_TRUE(state->pending.empty());
    const auto log = capture.text();
    EXPECT_NE(log.find(GetParam() ? R"("reason":"definition_deadline")" : R"("reason":"definition_cancelled")"),
              std::string::npos);
    EXPECT_NE(log.find(R"("outcome":"not_admitted")"), std::string::npos);
}
INSTANTIATE_TEST_SUITE_P(Submission, DefinitionWaitAdmission, testing::Bool(),
    [](const auto &info) { return info.param ? "Expired" : "Cancelled"; });

TEST_F(WorkerClientContract, LocalAdmissionRefusalDoesNotDispatchTask) {
    lemo::test::WorkerLogCapture capture;
    unsigned sent = 0, completed = 0;
    Rpc::handler = [&](const auto &, auto &output, auto) { if (dynamic_cast<lemo::wire::WorkerInventory *>(&output)) inventory(output); else ++sent; };
    auto result = client.submit_async("inc", task, [] { return std::shared_ptr<void>{}; }, [&] { ++completed; });
    Rpc::drain();
    EXPECT_EQ(result.get(), 1);
    EXPECT_EQ(sent, 0u);
    EXPECT_EQ(capture.text().find("task_submission_admission"), std::string::npos);
    EXPECT_EQ(completed, 1u);
}
TEST_F(WorkerClientContract, LifecycleReplyValidationAndUnsupportedCache) {
    std::string state = "draining";
    Rpc::handler = [&](const auto &, auto &output, auto kind) {
        EXPECT_EQ(kind, lemo::transport_detail::RpcClass::Lifecycle); dynamic_cast<lemo::wire::Ack &>(output).set_state(state);
    };
    EXPECT_FALSE(client.close_query("inc", "query"));
    EXPECT_FALSE(client.release_result("inc", "key"));
    state = "closed";
    EXPECT_TRUE(client.close_query("inc", "query"));
    state = "released";
    EXPECT_TRUE(client.release_result("inc", "key"));
    EXPECT_THROW(client.cancel("inc", task.spec.identity), std::runtime_error);
    state = "accepted";
    EXPECT_TRUE(client.cancel("inc", task.spec.identity));
    Rpc::handler = [](const auto &, auto &, auto) { throw lemo::RpcStatusError({grpc::StatusCode::UNIMPLEMENTED, "legacy"}); };
    lemo::CacheControlRequest request; request.action = lemo::CacheControlAction::Register;
    EXPECT_EQ(client.control_cache("inc", request).state, "unsupported");
}
TEST_F(WorkerClientContract, CacheReplyRequiresMatchingArtifactAndRegistrationEpochShape) {
    lemo::CacheControlRequest request; request.action = lemo::CacheControlAction::Register; request.cache_id = 7; request.registration = "reg";
    std::string state = "registered"; uint64_t epoch = 9; std::string artifact;
    Rpc::handler = [&](const auto &input, auto &output, auto) {
        const auto &sent = dynamic_cast<const lemo::wire::CacheControlRequest &>(input);
    EXPECT_TRUE(sent.terminal_rejection());
    EXPECT_EQ(sent.cache_id(), 7u);
        auto &reply = dynamic_cast<lemo::wire::CacheControlReply &>(output); reply.set_state(state); reply.set_registration_epoch(epoch); reply.set_artifact_key(artifact);
    };
    EXPECT_EQ(client.control_cache("inc", request).registration_epoch, 9u);
    epoch = 0;
    EXPECT_THROW(client.control_cache("inc", request), std::runtime_error);
    state = "published"; artifact = "object";
    EXPECT_EQ(client.control_cache("inc", request).artifact_key, "object");
    artifact.clear();
    EXPECT_THROW(client.control_cache("inc", request), std::runtime_error);
}
TEST_F(WorkerClientContract, LegacyTaskResultFallbackRejectsContradictoryPayload) {
    bool contradiction = false;
    Rpc::handler = [&](const auto &, auto &output, auto) {
        auto &reply = dynamic_cast<lemo::wire::TaskResultMetadata &>(output); reply.set_use_legacy(true);
        if (contradiction) reply.set_observation_sequence(1);
    };
    EXPECT_TRUE(client.fetch_task_result("inc", task.spec.identity).use_legacy);
    contradiction = true;
    EXPECT_THROW(client.fetch_task_result("inc", task.spec.identity), std::runtime_error);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
