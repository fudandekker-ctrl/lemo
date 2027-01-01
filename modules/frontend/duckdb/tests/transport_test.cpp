#include "gtest_runner.hpp"
#include "../src/client.hpp"
#include "lemo/protocol/result_wire.hpp"
#include <duckdb_frontend.grpc.pb.h>
#include <grpcpp/grpcpp.h>
#include <atomic>
#include <sstream>
#include <unistd.h>

namespace lemo::duckdb_frontend {
namespace {
struct Counters {
    std::atomic<int> submissions{0}, opens{0}, first{0}, second{0}, closes{0}, releases{0};
    std::atomic<int> submitter{-1}, reader{-1};
    bool lose_submission = false, different_pools = false, interrupt_wait = false;
    int busy_waits = 0;
    bool lose_batch = false;
    bool lose_wait_on_peer = false;
    std::atomic<int> waiter{-1};
    std::atomic<int> cancels{0}, waits{0};
    std::atomic<int> foreign_calls{0};
};

class Replica final : public wire::DuckDBFrontend::Service {
public:
    Replica(Counters &counts, int id) : counts_(counts), id_(id) {
        grpc::ServerBuilder builder;
        int port = 0;
        builder.AddListeningPort("127.0.0.1:0", grpc::InsecureServerCredentials(), &port);
        builder.RegisterService(this);
        server_ = builder.BuildAndStart();
        if (!server_ || !port) throw std::runtime_error("failed to start frontend fixture");
        address = "127.0.0.1:" + std::to_string(port);
    }
    ~Replica() override {
        server_->Shutdown();
        server_->Wait();
    }
    std::string address;
    grpc::Status Ready(grpc::ServerContext *, const wire::Empty *, wire::DuckDBReady *reply) override {
        reply->set_pool(counts_.different_pools ? std::to_string(id_) : "test");
        return grpc::Status::OK;
    }
    grpc::Status Execute(grpc::ServerContext *, const wire::DuckDBSql *request, wire::DuckDBRead *reply) override {
        EXPECT_EQ(request->sql(), "SELECT k FROM orders");
        EXPECT_FALSE(request->has_query_partitions());
        EXPECT_FALSE(request->has_explain_sql());
        ++counts_.submissions;
        counts_.submitter = id_;
        if (counts_.lose_submission) return {grpc::StatusCode::UNAVAILABLE, "lost submission response"};
        reply->set_query_id("q-test");
        *reply->add_schema() = protobuf::to_wire(schema_.front());
        return grpc::Status::OK;
    }
    grpc::Status WaitQuery(grpc::ServerContext *, const wire::WaitQueryRequest *request, wire::QueryStatus *out) override {
        EXPECT_EQ(request->request_id(), "q-test");
        EXPECT_EQ(request->wait_ms(), 500U);
        const auto attempt = ++counts_.waits;
        if (attempt <= counts_.busy_waits)
            return {grpc::StatusCode::RESOURCE_EXHAUSTED, "query wait registry busy; retry the same query"};
        if (counts_.lose_wait_on_peer && id_ != counts_.submitter.load())
            return {grpc::StatusCode::UNAVAILABLE, "replica down"};
        counts_.waiter = id_;
        out->set_id(request->request_id());
        if (counts_.interrupt_wait) {
            if (attempt == 1) return {grpc::StatusCode::INVALID_ARGUMENT, "wait failed"};
            EXPECT_EQ(counts_.cancels.load(), 1);
            out->set_state(counts_.waits == 2 ? "running" : "cancelled");
            return grpc::Status::OK;
        }
        out->set_state("succeeded");
        return grpc::Status::OK;
    }
    grpc::Status OpenResult(grpc::ServerContext *, const wire::OpenResultRequest *request,
                            wire::ResultDescriptor *out) override {
        EXPECT_EQ(request->request_id(), "q-test");
        ++counts_.opens;
        *out = protobuf::to_wire(ResultDescriptor{"token", schema_, {}});
        return grpc::Status::OK;
    }
    grpc::Status FetchBatch(grpc::ServerContext *, const wire::FetchBatchRequest *request,
                            wire::FetchBatchResponse *out) override {
        EXPECT_EQ(request->request_id(), "q-test");
        EXPECT_EQ(request->cursor_id(), "duckdb-" + std::to_string(getpid()));
        const auto seq = request->sequence();
        EXPECT_LE(seq, 1U);
        if (!seq) ++counts_.first;
        else if (++counts_.second == 1 && counts_.lose_batch) return {grpc::StatusCode::UNAVAILABLE, "replica down"};
        else counts_.reader = id_;
        out->set_sequence(seq);
        *out->mutable_batch() = protobuf::to_wire(ResultBatch{seq, 1, seq == 1, {{seq ? "20" : "10"}}});
        return grpc::Status::OK;
    }
    grpc::Status CancelQuery(grpc::ServerContext *, const wire::QueryId *, wire::Ack *out) override {
        if (counts_.submitter.load() != id_) ++counts_.foreign_calls;
        ++counts_.cancels;
        out->set_state(counts_.interrupt_wait ? "accepted" : "terminal");
        return grpc::Status::OK;
    }
    grpc::Status CloseResult(grpc::ServerContext *, const wire::CloseResultRequest *r, wire::Ack *out) override {
        EXPECT_EQ(r->request_id(), "q-test");
        if (counts_.submitter.load() != id_) ++counts_.foreign_calls;
        ++counts_.closes;
        out->set_state("closed");
        return grpc::Status::OK;
    }
    grpc::Status ReleaseQuery(grpc::ServerContext *, const wire::QueryId *r, wire::Ack *out) override {
        EXPECT_EQ(r->request_id(), "q-test");
        if (counts_.submitter.load() != id_) ++counts_.foreign_calls;
        ++counts_.releases;
        if (counts_.interrupt_wait) EXPECT_EQ(counts_.waits.load(), 3);
        out->set_state("released");
        return grpc::Status::OK;
    }
private:
    Counters &counts_;
    const int id_;
    const LogicalSchema schema_{{1, "k", {LogicalTypeId::BigInt}, true}};
    std::unique_ptr<grpc::Server> server_;
};

TEST(DuckDBFrontendTransport, BusyWaitRecoversOnSingleReplicaWithoutResubmission) {
    Counters counts;
    counts.busy_waits = 3;
    Replica replica(counts, 0);
    std::ostringstream output;
    run_query(replica.address, "SELECT k FROM orders", output);
    EXPECT_EQ(counts.submissions.load(), 1);
    EXPECT_EQ(counts.waits.load(), 4);
    EXPECT_EQ(counts.cancels.load(), 0);
    EXPECT_EQ(counts.opens.load(), 1);
    EXPECT_EQ(counts.closes.load(), 1);
    EXPECT_EQ(counts.releases.load(), 1);
    EXPECT_EQ(output.str(), "10\n20\n");
}
TEST(DuckDBFrontendTransport, BusyWaitTriesOtherReplicaFirst) {
    Counters counts;
    counts.busy_waits = 1;
    Replica a(counts, 0), b(counts, 1);
    std::ostringstream output;
    run_query(a.address + "," + b.address, "SELECT k FROM orders", output);
    EXPECT_NE(counts.submitter.load(), counts.waiter.load());
    EXPECT_EQ(counts.waits.load(), 2);
    EXPECT_EQ(counts.submissions.load(), 1);
    EXPECT_EQ(output.str(), "10\n20\n");
}
TEST(DuckDBFrontendTransport, PersistentBusyWaitStopsAndCleansUp) {
    Counters counts;
    counts.busy_waits = 100;
    Replica replica(counts, 0);
    std::ostringstream output;
    EXPECT_THROW(run_query(replica.address, "SELECT k FROM orders", output), std::runtime_error);
    EXPECT_EQ(counts.waits.load(), 8);
    EXPECT_EQ(counts.submissions.load(), 1);
    EXPECT_EQ(counts.opens.load(), 0);
    EXPECT_EQ(counts.cancels.load(), 1);
    EXPECT_EQ(counts.releases.load(), 1);
    EXPECT_TRUE(output.str().empty());
}
TEST(DuckDBFrontendTransport, BusyWaitRevisitsKnownPeerAfterFailoverError) {
    Counters counts;
    counts.busy_waits = 1;
    counts.lose_wait_on_peer = true;
    Replica a(counts, 0), b(counts, 1);
    std::ostringstream output;
    run_query(a.address + "," + b.address, "SELECT k FROM orders", output);
    EXPECT_EQ(counts.waiter.load(), counts.submitter.load());
    EXPECT_EQ(counts.waits.load(), 3);
    EXPECT_EQ(counts.submissions.load(), 1);
    EXPECT_EQ(counts.cancels.load(), 0);
    EXPECT_EQ(output.str(), "10\n20\n");
}
TEST(DuckDBFrontendTransport, ReplayOnlyOutstandingBatchOnAnotherReplica) {
    Counters counts;
    counts.lose_batch = true;
    Replica a(counts, 0), b(counts, 1);
    std::ostringstream output;
    run_query(a.address + "," + b.address, "SELECT k FROM orders", output);
    EXPECT_EQ(output.str(), "10\n20\n");
    EXPECT_NE(counts.submitter.load(), counts.reader.load());
    EXPECT_EQ(counts.submissions.load(), 1);
    EXPECT_EQ(counts.opens.load(), 1);
    EXPECT_EQ(counts.first.load(), 1);
    EXPECT_EQ(counts.second.load(), 2);
    EXPECT_EQ(counts.closes.load(), 1);
    EXPECT_EQ(counts.releases.load(), 1);
}
TEST(DuckDBFrontendTransport, ForeignPoolCannotReceiveQueryOrCleanup) {
    Counters counts;
    counts.lose_batch = true;
    counts.different_pools = true;
    Replica a(counts, 0), b(counts, 1);
    std::ostringstream output;
    try {
        run_query(a.address + "," + b.address, "SELECT k FROM orders", output);
        FAIL() << "mismatched pool accepted";
    } catch (const std::runtime_error &error) {
        EXPECT_NE(std::string(error.what()).find("incompatible DuckDB frontend"), std::string::npos);
    }
    EXPECT_EQ(output.str(), "10\n");
    EXPECT_EQ(counts.submissions.load(), 1);
    EXPECT_EQ(counts.second.load(), 1);
    EXPECT_EQ(counts.foreign_calls.load(), 0);
    EXPECT_EQ(counts.closes.load(), 1);
    EXPECT_EQ(counts.releases.load(), 1);
}
TEST(DuckDBFrontendTransport, AcceptedCancellationWaitsForTerminalRelease) {
    Counters counts;
    counts.interrupt_wait = true;
    Replica replica(counts, 0);
    std::ostringstream output;
    EXPECT_THROW(run_query(replica.address, "SELECT k FROM orders", output), std::runtime_error);
    EXPECT_EQ(counts.submissions.load(), 1);
    EXPECT_EQ(counts.cancels.load(), 1);
    EXPECT_EQ(counts.opens.load(), 0);
    EXPECT_EQ(counts.releases.load(), 1);
}
TEST(DuckDBFrontendTransport, LostSubmissionIsNotReplayed) {
    Counters counts;
    counts.lose_submission = true;
    Replica a(counts, 0), b(counts, 1);
    std::ostringstream output;
    try {
        run_query(a.address + "," + b.address, "SELECT k FROM orders", output);
        FAIL() << "missing unknown submission";
    } catch (const std::runtime_error &error) {
        EXPECT_NE(std::string(error.what()).find("submission status unknown"), std::string::npos);
    }
    EXPECT_EQ(counts.submissions.load(), 1);
    EXPECT_EQ(counts.opens.load(), 0);
    EXPECT_TRUE(output.str().empty());
}
} // namespace
} // namespace lemo::duckdb_frontend

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
