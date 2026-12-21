#include "gtest_runner.hpp"
#include "lemo/common/wire_namespace.hpp"
#include "lemo/transport/grpc.hpp"
#include <transport.grpc.pb.h>
#include <google/protobuf/message.h>

namespace lemo::client_fixture {
std::function<void(const google::protobuf::Message &, google::protobuf::Message &, transport_detail::RpcClass)> reply;
unsigned calls = 0;
std::vector<int> budgets;
}
namespace lemo {
// Replace only the RPC boundary. Requests and replies remain generated messages;
// the included production client retains its validation and conversion logic.
template<class Response, class Stub, class Request, class Method>
Response cluster_fixture_rpc(const Endpoint &, int timeout_ms, const Request &request, Method,
    transport_detail::RpcClass kind = transport_detail::RpcClass::Control, const CancellationContext &cancelled = {}) {
    cancelled(); ++client_fixture::calls; client_fixture::budgets.push_back(timeout_ms); Response response; client_fixture::reply(request, response, kind); return response;
}
template<class Response, class Stub, class Request, class Start, class Done>
void cluster_fixture_rpc_async(const Endpoint &, int, Request request, Start, Done done,
    transport_detail::RpcClass kind = transport_detail::RpcClass::Control, const CancellationContext &cancelled = {}) {
    Response response; std::exception_ptr error;
    try { cancelled(); ++client_fixture::calls; client_fixture::reply(request, response, kind); } catch (...) { error = std::current_exception(); }
    done(std::move(response), error);
}
}
#define invoke_rpc cluster_fixture_rpc
#define invoke_rpc_async cluster_fixture_rpc_async
#include "../src/cluster.cpp"
#undef invoke_rpc_async
#undef invoke_rpc

namespace {
class ClusterClientContract : public testing::Test {
protected:
    lemo::ClusterClient client{{"127.0.0.1", 12345}, 100};
    void SetUp() override { lemo::client_fixture::calls = 0; lemo::client_fixture::budgets.clear(); }
    void TearDown() override { lemo::client_fixture::reply = {}; }
};
TEST_F(ClusterClientContract, ReadOnlyMetadataRetriesBusyWithSameRequestAndShrinkingBudget) {
    for (unsigned method = 0; method < 3; ++method) {
        lemo::client_fixture::calls = 0;
        lemo::client_fixture::budgets.clear();
        std::string identity;
        lemo::client_fixture::reply = [&](const auto &input, auto &output, auto kind) {
            EXPECT_EQ(kind, lemo::transport_detail::RpcClass::Control);
            if (identity.empty()) identity = input.SerializeAsString();
            EXPECT_EQ(input.SerializeAsString(), identity);
            if (lemo::client_fixture::calls < 3)
                throw lemo::WorkerBusy("metadata registry busy");
            if (auto *reply = dynamic_cast<lemo::wire::NativeDescribeResponse *>(&output)) reply->set_result("ok");
            if (auto *reply = dynamic_cast<lemo::wire::PlanExplanationResponse *>(&output)) reply->set_description("ok");
        };
        if (method == 0) EXPECT_EQ(client.describe_native("principal", "analysis"), "ok");
        if (method == 1) EXPECT_EQ(client.explain_plan("principal", 1, "plan"), "ok");
        if (method == 2) EXPECT_TRUE(client.read_context("principal", {}).empty());
        EXPECT_EQ(lemo::client_fixture::calls, 3u);
        const auto &budgets = lemo::client_fixture::budgets;
        ASSERT_EQ(budgets.size(), 3u);
        EXPECT_EQ(budgets[0], 100);
        EXPECT_LT(budgets[1], budgets[0]);
        EXPECT_LT(budgets[2], budgets[1]);
    }
}
TEST_F(ClusterClientContract, MetadataRetriesAreBoundedAndDoNotReplayPermanentErrors) {
    for (auto status : {grpc::StatusCode::INVALID_ARGUMENT, grpc::StatusCode::UNAVAILABLE,
                        grpc::StatusCode::CANCELLED, grpc::StatusCode::DEADLINE_EXCEEDED}) {
        lemo::client_fixture::calls = 0;
        lemo::client_fixture::reply = [status](const auto &, auto &, auto) {
            throw lemo::RpcStatusError(grpc::Status(status, "stop"));
        };
        EXPECT_THROW(client.describe_native("principal", "analysis"), lemo::RpcStatusError);
        EXPECT_EQ(lemo::client_fixture::calls, 1u);
    }
    lemo::client_fixture::calls = 0;
    lemo::client_fixture::reply = [](const auto &, auto &, auto) {
        throw lemo::WorkerBusy("busy");
    };
    lemo::ClusterClient roomy{{"127.0.0.1", 12345}, 1000};
    EXPECT_THROW(roomy.describe_native("principal", "analysis"), lemo::WorkerBusy);
    EXPECT_EQ(lemo::client_fixture::calls, 8u);
    lemo::client_fixture::calls = 0;
    lemo::ClusterClient short_budget{{"127.0.0.1", 12345}, 1};
    EXPECT_THROW(short_budget.describe_native("principal", "analysis"), lemo::WorkerBusy);
    EXPECT_EQ(lemo::client_fixture::calls, 1u);
    lemo::client_fixture::calls = 0;
    EXPECT_THROW(client.call<lemo::wire::QuerySubmission>(lemo::wire::SubmitPlanRequest{},
        &lemo::wire::Cluster::Stub::SubmitPlan), lemo::WorkerBusy);
    EXPECT_EQ(lemo::client_fixture::calls, 1u);
}
TEST_F(ClusterClientContract, DescriptionLimitsRejectBeforeDispatchAndKeepRequestFields) {
    EXPECT_THROW(client.describe_native("", "analysis"), std::runtime_error);
    EXPECT_THROW(client.describe_native(std::string(257, 'p'), "analysis"), std::runtime_error);
    EXPECT_THROW(client.describe_native("principal", std::string(512 * 1024 + 1, 'x')), std::runtime_error);
    EXPECT_EQ(lemo::client_fixture::calls, 0u);
    lemo::client_fixture::reply = [](const auto &input, auto &output, auto kind) {
        const auto &request = dynamic_cast<const lemo::wire::NativeDescribeRequest &>(input);
        EXPECT_EQ(request.principal(), "principal");
    EXPECT_EQ(request.analysis(), "analysis");
        EXPECT_EQ(kind, lemo::transport_detail::RpcClass::Control);
        dynamic_cast<lemo::wire::NativeDescribeResponse &>(output).set_result("description");
    };
    EXPECT_EQ(client.describe_native("principal", "analysis"), "description");
}
TEST_F(ClusterClientContract, OversizedDescriptionReplyRejected) {
    lemo::client_fixture::reply = [](const auto &, auto &output, auto) {
        dynamic_cast<lemo::wire::NativeDescribeResponse &>(output).set_result(std::string(512 * 1024 + 1, 'x'));
    };
    EXPECT_THROW(client.describe_native("principal", "analysis"), std::runtime_error);
    EXPECT_EQ(lemo::client_fixture::calls, 1u);
}
TEST_F(ClusterClientContract, ExplanationPartitionBoundsAndRequestIdentity) {
    for (const auto count : {0u, 4097u, 10000u, 10001u}) {
        EXPECT_THROW(client.explain_plan("principal", count, "plan"), std::runtime_error);
        const auto rejects_before_encoding = [&](auto submit) {
            try { submit(); FAIL() << "out-of-range count accepted"; }
            catch (const std::runtime_error &error) {
                EXPECT_STREQ(error.what(), "network protocol: query_partitions must be in 1..4096");
            }
        };
        for (const bool cursor : {false, true})
            rejects_before_encoding([&] { client.submit_plan(count, "principal", lemo::NativeQuery{}, cursor); });
        rejects_before_encoding([&] { client.submit_write("op", count, "principal", lemo::StatementPlan{}); });
    }
    EXPECT_EQ(lemo::client_fixture::calls, 0u);
    lemo::client_fixture::reply = [](const auto &input, auto &output, auto) {
        const auto &request = dynamic_cast<const lemo::wire::PlanExplanationRequest &>(input);
        EXPECT_EQ(request.principal(), "principal");
        EXPECT_EQ(request.partitions(), 4096u);
        EXPECT_EQ(request.plan(), "plan");
        dynamic_cast<lemo::wire::PlanExplanationResponse &>(output).set_description("explain");
    };
    EXPECT_EQ(client.explain_plan("principal", 4096, "plan"), "explain");
}
TEST_F(ClusterClientContract, LifecycleAcknowledgementsRejectUnknownStates) {
    std::string state = "accepted";
    lemo::client_fixture::reply = [&](const auto &, auto &output, auto kind) {
        EXPECT_EQ(kind, lemo::transport_detail::RpcClass::Lifecycle); dynamic_cast<lemo::wire::Ack &>(output).set_state(state);
    };
    EXPECT_TRUE(client.cancel_query("query")); state = "terminal";
    EXPECT_FALSE(client.cancel_query("query"));
    state = "unknown";
    EXPECT_THROW(client.cancel_query("query"), std::runtime_error);
    EXPECT_THROW(client.release_query("query"), std::runtime_error); state = "released";
    EXPECT_NO_THROW(client.release_query("query"));
    state = "closed";
    EXPECT_NO_THROW(client.close_result("query", "cursor"));
    state = "released";
    EXPECT_THROW(client.close_result("query", "cursor"), std::runtime_error);
}
TEST_F(ClusterClientContract, FetchPreservesSequenceAndAsyncCompletionOnValidationFailure) {
    uint64_t sequence = 7; bool error = false;
    lemo::client_fixture::reply = [&](const auto &input, auto &output, auto kind) {
        const auto &request = dynamic_cast<const lemo::wire::FetchBatchRequest &>(input);
        EXPECT_EQ(request.request_id(), "query");
    EXPECT_EQ(request.cursor_id(), "cursor");
    EXPECT_EQ(request.sequence(), 7u);
        EXPECT_EQ(kind, lemo::transport_detail::RpcClass::Control);
        auto &response = dynamic_cast<lemo::wire::FetchBatchResponse &>(output); response.set_sequence(sequence);
        if (error) { response.mutable_error()->set_sqlstate("22012"); response.mutable_error()->set_message("division by zero"); }
        else response.mutable_batch();
    };
    EXPECT_EQ(client.fetch_batch("query", "cursor", 7).sequence(), 7u); sequence = 8;
    EXPECT_THROW(client.fetch_batch("query", "cursor", 7), std::runtime_error);
    unsigned completed = 0; auto invalid = client.fetch_batch_async("query", "cursor", 7, {}, [&] { ++completed; });
    EXPECT_THROW(invalid.get(), std::runtime_error);
    EXPECT_EQ(completed, 1u);
    sequence = 7; error = true;
    try { client.fetch_batch("query", "cursor", 7); FAIL() << "missing result error"; }
    catch (const lemo::ResultFetchError &e) { EXPECT_EQ(std::string(e.what()), "division by zero"); }
    auto failed = client.fetch_batch_async("query", "cursor", 7, {}, [&] { ++completed; });
    EXPECT_THROW(failed.get(), lemo::ResultFetchError);
    EXPECT_EQ(completed, 2u);
}
struct BadFetch { const char *name; const char *state; const char *message; bool has_payload; };
class ClusterFetchInvalid : public ClusterClientContract, public testing::WithParamInterface<BadFetch> {};
TEST_P(ClusterFetchInvalid, RejectsInvalidErrorEnvelope) {
    lemo::client_fixture::reply = [&](const auto &, auto &output, auto) {
        auto &response = dynamic_cast<lemo::wire::FetchBatchResponse &>(output); response.set_sequence(0);
        if (GetParam().has_payload) { response.mutable_error()->set_sqlstate(GetParam().state); response.mutable_error()->set_message(GetParam().message); }
    };
    EXPECT_THROW(client.fetch_batch("query", "cursor", 0), std::runtime_error);
}
INSTANTIATE_TEST_SUITE_P(Errors, ClusterFetchInvalid, testing::Values(
    BadFetch{"MissingPayload", "", "", false}, BadFetch{"SuccessState", "00000", "bad", true},
    BadFetch{"ShortState", "2201", "bad", true}, BadFetch{"LowercaseState", "22a12", "bad", true}), [](const auto &info) { return info.param.name; });
TEST_F(ClusterClientContract, ReadContextCountAndInvalidResultLimitsReject) {
    lemo::client_fixture::reply = [](const auto &, auto &, auto) {};
    EXPECT_THROW(client.read_context("principal", {"table"}), std::runtime_error);
    lemo::ResultLimits limits; limits.rows = 0; const auto before = lemo::client_fixture::calls;
    EXPECT_THROW(client.open_result("query", "cursor", limits), std::invalid_argument);
    EXPECT_EQ(lemo::client_fixture::calls, before);
    EXPECT_THROW(client.wait_query("query", 0), std::runtime_error);
    EXPECT_THROW(client.wait_query("query", 1001), std::runtime_error);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
