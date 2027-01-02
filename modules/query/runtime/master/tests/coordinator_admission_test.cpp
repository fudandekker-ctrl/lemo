#include "gtest_runner.hpp"
#include "../src/query/query_registry.hpp"
#include "../src/query/projection_tickets.hpp"
#include "../src/query/source_proposal_trace.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/master/task_scheduler.hpp"
#include <filesystem>
#include <fstream>
#include <iostream>
#include <unistd.h>

namespace {
lemo::SchedulingHooks empty_cluster_hooks() {
    lemo::SchedulingHooks hooks;
    hooks.discover = [] { return std::vector<lemo::SchedulingWorker>{}; };
    hooks.reserve = [](const auto &, const auto &) { return false; };
    hooks.release = [](const auto &, const auto &) {};
    hooks.valid = [](const auto &) { return false; };
    hooks.accept = [](const auto &, const auto &) { return false; };
    hooks.finish_query = [](const auto &, const auto &, bool) {};
    return hooks;
}

class MasterQueryRegistry : public ::testing::Test {
protected:
    struct Query {
        std::string id;
        bool archive_committed = false;
        uint64_t archive_expiry = 0;
    };
    lemo::master_detail::QueryRegistry<Query> registry;
    static std::shared_ptr<Query> entry(const std::string &id, uint64_t expiry = 0) {
        return std::make_shared<Query>(Query{id, expiry != 0, expiry});
    }
};

TEST_F(MasterQueryRegistry, ProjectionGrantExpiresBeforePayloadAdmission) {
    using namespace lemo;
    auto path = (std::filesystem::temp_directory_path() / "lemo-grant-key-XXXXXX").string();
    const int fd = ::mkstemp(path.data());
    ASSERT_GE(fd, 0);
    const auto secret = MessageKey::nonce();
    const auto written = ::write(fd, secret.data(), secret.size());
    ::close(fd);
    struct Cleanup {
        std::string path;
        ~Cleanup() { ::unlink(path.c_str()); }
    } cleanup{path};
    ASSERT_EQ(written, 32);
    const MessageKey key(path.c_str());
    wire::ReadContextRequest request;
    request.set_principal("reader");
    request.add_sources("orders");
    *request.mutable_projection() = projection_wire::hello(key, "reader", {"orders"}, 1);
    wire::ReadContextResponse response;
    const SourceBinding binding{"orders", {{1, "k", {LogicalTypeId::BigInt}, true}},
        SourceSnapshot{"orders-id", 7, "file:///orders.metadata.json", 31}};
    *response.add_bindings() = protobuf::to_wire(binding);
    ProjectionTickets tickets;
    auto different_engine = request;
    different_engine.mutable_projection()->set_engine("different-build");
    tickets.offer(key, different_engine, response);
    EXPECT_FALSE(response.has_projection());
    tickets.offer(key, request, response, false, std::chrono::steady_clock::now() -
        std::chrono::seconds(projection_wire::ttl_seconds));
    ASSERT_TRUE(response.has_projection());
    wire::ProjectionPayload payload;
    payload.add_aliases("orders");
    payload.set_environment("fixture");
    payload.set_logical_plan("opaque");
    *payload.add_output() = protobuf::to_wire(binding.source_schema.front());
    const auto expired = projection_wire::seal(key, response.projection(), payload, false);
    EXPECT_THROW(tickets.consume(key, expired, "reader", 1, false), std::invalid_argument);
    response.clear_projection();
    tickets.offer(key, request, response);
    ASSERT_TRUE(response.has_projection());
    ASSERT_FALSE(response.projection().shared_join_allowed());
    auto upgraded = response.projection();
    upgraded.set_shared_join_allowed(true);
    EXPECT_THROW(projection_wire::verify_grant(key, request.projection(), {binding}, upgraded), std::invalid_argument);
    auto malformed = response.projection();
    malformed.set_ttl_seconds(0);
    EXPECT_THROW(projection_wire::verify_grant(key, request.projection(), {binding}, malformed), std::invalid_argument);
    projection_wire::verify_grant(key, request.projection(), {binding}, response.projection());
    const auto valid = projection_wire::seal(key, response.projection(), payload, false);
    EXPECT_NE(valid.ticket(), expired.ticket());
    EXPECT_EQ(tickets.consume(key, valid, "reader", 1, false)->source().table, "orders");
    EXPECT_THROW(tickets.consume(key, valid, "reader", 1, false), std::invalid_argument);

    response.clear_projection();
    tickets.offer(key, request, response, true);
    ASSERT_TRUE(response.projection().shared_join_allowed());
    projection_wire::verify_grant(key, request.projection(), {binding}, response.projection());
    auto downgraded = response.projection();
    downgraded.set_shared_join_allowed(false);
    EXPECT_THROW(projection_wire::verify_grant(key, request.projection(), {binding}, downgraded), std::invalid_argument);
    const auto shared = projection_wire::seal(key, response.projection(), payload, false);
    EXPECT_TRUE(tickets.consume(key, shared, "reader", 1, false)->shared_join_allowed());

    // An identical schema is not evidence of the same source or snapshot.
    const SourceBinding other{"items", binding.source_schema,
        SourceSnapshot{"items-id", 8, "file:///items.metadata.json", 44}};
    request.add_sources("items");
    *response.add_bindings() = protobuf::to_wire(other);
    response.clear_projection();
    EXPECT_THROW(tickets.offer(key, request, response), std::invalid_argument);
    *request.mutable_projection() = projection_wire::hello(key, "reader", {"orders", "items"}, 1);
    auto reversed = request;
    reversed.mutable_sources()->SwapElements(0, 1);
    EXPECT_THROW(tickets.offer(key, reversed, response), std::invalid_argument);
    tickets.offer(key, request, response, true);
    ASSERT_TRUE(response.has_projection());
    EXPECT_FALSE(response.projection().shared_join_allowed());
    const auto &grant = response.projection();
    auto stale = other;
    ++stale.snapshot->snapshot_id;
    EXPECT_THROW(projection_wire::verify_grant(key, request.projection(), {binding, stale}, grant),
        std::invalid_argument);
    EXPECT_THROW(projection_wire::verify_grant(key, request.projection(), {other, binding}, grant),
        std::invalid_argument);
    projection_wire::verify_grant(key, request.projection(), {binding, other}, grant);
    const auto missing_alias = projection_wire::seal(key, grant, payload, false);
    EXPECT_THROW(tickets.consume(key, missing_alias, "reader", 1, false), std::invalid_argument);
    payload.add_aliases("i");
    const auto reused = projection_wire::seal(key, grant, payload, false);
    EXPECT_THROW(tickets.consume(key, reused, "reader", 1, false), std::invalid_argument);
    response.clear_projection();
    tickets.offer(key, request, response);
    const auto both = projection_wire::seal(key, response.projection(), payload, false);
    const auto admitted = tickets.consume(key, both, "reader", 1, false);
    ASSERT_TRUE(admitted->right());
    EXPECT_EQ(admitted->source().table, "orders");
    EXPECT_EQ(admitted->right()->table, "items");
    EXPECT_EQ(admitted->right()->alias, "i");
    EXPECT_EQ(admitted->right()->definition.snapshot->snapshot_id, 44);
    EXPECT_THROW(tickets.consume(key, both, "reader", 1, false), std::invalid_argument);
}

TEST_F(MasterQueryRegistry, ExecutionAndQueueBoundariesExcludeTerminalQueries) {
    EXPECT_TRUE(registry.can_dispatch(4095));
    EXPECT_FALSE(registry.can_dispatch(4096));
    EXPECT_TRUE(registry.can_admit(4095));
    EXPECT_FALSE(registry.can_admit(4096));
    for (unsigned i = 0; i < 8193; ++i)
        registry.restore(entry("history-" + std::to_string(i), 300));
    for (unsigned i = 0; i < 8192; ++i)
        registry.admit(entry(std::to_string(i)), i < 4096 ? 0 : i - 4096);
    EXPECT_EQ(registry.active().size(), 8192u);
    EXPECT_THROW(registry.admit(entry("excess"), 0), std::runtime_error);
    auto first = registry.find("0");
    registry.finish("0");
    EXPECT_EQ(registry.find("0"), first);
    EXPECT_TRUE(registry.can_admit(4095));
    EXPECT_THROW(registry.admit(entry("excess"), 4096), std::runtime_error);
    registry.admit(entry("replacement"), 4095);
    registry.erase(*first);
    EXPECT_FALSE(registry.find("0"));
    EXPECT_FALSE(registry.can_admit(0));
}

TEST_F(MasterQueryRegistry, DetachedResultsWakeOnlyForReadOrExpiry) {
    auto result = entry("published", 300);
    registry.admit(result, 0);
    registry.finish(result->id);
    registry.detach(*result);
    registry.detach(*result);
    auto pending = entry("pending");
    registry.restore(pending);
    auto other = entry("restored", 500);
    registry.restore(other);
    auto monitored = [&] {
        std::size_t count = 0;
        for (auto group : registry.monitored()) count += group->size();
        return count;
    };
    registry.wake_expired(299);
    EXPECT_EQ(monitored(), 1u);
    registry.attach(*result);
    EXPECT_EQ(monitored(), 2u);
    EXPECT_TRUE(registry.active().empty());
    registry.detach(*result);
    registry.wake_expired(300);
    EXPECT_EQ(monitored(), 2u);
    EXPECT_EQ(registry.find(result->id), result);
    registry.erase(*other);
    registry.wake_expired(500);
    EXPECT_EQ(registry.size(), 2u);
    EXPECT_EQ(monitored(), 2u);
}

class CoordinatorJobDiagnostics : public ::testing::Test {
protected:
    const std::filesystem::path root = std::filesystem::temp_directory_path() /
        ("lemo-job-diagnostics-" + std::to_string(getpid()));
    const std::filesystem::path job = root / "job";
    const std::filesystem::path spool = root / ".query-logs";

    void SetUp() override {
        ASSERT_TRUE(std::filesystem::create_directory(root));
        owned_ = true;
    }
    void TearDown() override {
        lemo::drain_logging();
        if (owned_) std::filesystem::remove_all(root);
    }
    std::shared_ptr<const lemo::NetworkCoordinator::Diagnostics> record(bool preparation) {
        auto scheduler = std::make_shared<lemo::TaskSchedulerImpl>();
        lemo::NetworkCoordinator coordinator(job, {}, empty_cluster_hooks(), scheduler, spool, {}, {}, preparation);
        auto logs = coordinator.diagnostics();
        EXPECT_TRUE(logs->events.append_text("accepted event"));
        return logs;
    }
private:
    bool owned_ = false;
};

TEST_F(CoordinatorJobDiagnostics, DisabledProposalHasNoCapture) {
    uint64_t sequence = 0;
    EXPECT_TRUE(lemo::detail::observe_source_proposal(false, sequence,
        [](auto *trace) { EXPECT_EQ(trace, nullptr); return true; },
        [](const auto &, const char *) { ADD_FAILURE() << "unexpected emission"; }));
    EXPECT_EQ(sequence, 0u);
}

TEST_F(CoordinatorJobDiagnostics, RepeatedProposalAndRejectedLog) {
    uint64_t sequence = 0, attempts = 0;
    auto reject = [&](const auto &trace, const char *status) {
        EXPECT_EQ(trace.sequence, ++attempts);
        EXPECT_STREQ(status, "completed");
        lemo::AsyncLogFile unavailable;
        lemo::LogRecord event("master", "aqe", "DEBUG", "adaptive_source_proposal");
        event.field("proposal_seq", trace.sequence).field("plan_sha256", "same-digest");
        EXPECT_FALSE(unavailable.append(std::move(event)));
    };
    for (bool outcome : {false, true})
        EXPECT_EQ(lemo::detail::observe_source_proposal(true, sequence,
            [=](auto *) { return outcome; }, reject), outcome);
    EXPECT_EQ(attempts, 2u);
}

TEST_F(CoordinatorJobDiagnostics, WorkerRejectionSkipsSourceValidation) {
    lemo::detail::SourceProposalTrace trace{};
    int calls = 0;
    EXPECT_FALSE(trace.check_admission([] { return false; }, [&] { ++calls; return true; }));
    trace.begin_receipt(false, false);
    EXPECT_EQ(calls, 0);
    EXPECT_STREQ(trace.reason, "worker-capability-rejected");
    EXPECT_STREQ(trace.installation, "not_installed");
}

TEST_F(CoordinatorJobDiagnostics, SourceRejectionOverridesGenericAdmissionReason) {
    lemo::detail::SourceProposalTrace trace{};
    EXPECT_FALSE(trace.check_admission([] { return true; }, [] { return false; }));
    trace.admission.outcome = "worker-capability-rejected";
    trace.begin_receipt(false, false);
    EXPECT_STREQ(trace.reason, "source-validation-rejected");
}

TEST_F(CoordinatorJobDiagnostics, RevisionLimitsAndAbortAreNotWorkerRejections) {
    for (auto limit : {"revision-count-limit", "revision-byte-limit"}) {
        lemo::detail::SourceProposalTrace trace{};
        trace.admission.outcome = limit;
        trace.begin_receipt(false, false);
        EXPECT_STREQ(trace.reason, limit);
    }
    lemo::detail::SourceProposalTrace aborted{};
    aborted.begin_receipt(true, false);
    EXPECT_STREQ(aborted.installation, "not_installed");
    EXPECT_STREQ(aborted.reason, "aborted-before-write");
}

TEST_F(CoordinatorJobDiagnostics, ReceiptFailurePreservesInstallationAndError) {
    uint64_t sequence = 0;
    int attempts = 0;
    struct ReceiptFailure {};
    auto fail = [](auto *trace) -> bool {
        trace->begin_receipt(true, true);
        throw ReceiptFailure{};
    };
    auto capture = [&](const auto &trace, const char *status) {
        ++attempts;
        EXPECT_STREQ(status, "failed");
        EXPECT_STREQ(trace.installation, "installed");
        EXPECT_STREQ(trace.step, "receipt");
        EXPECT_FALSE(trace.receipt);
        throw std::runtime_error("diagnostic capture failed");
    };
    EXPECT_THROW(lemo::detail::observe_source_proposal(true, sequence, fail, capture), ReceiptFailure);
    EXPECT_EQ(attempts, 1);
}

TEST_F(CoordinatorJobDiagnostics, PreparationRetainsEventsWithoutJobLink) {
    const auto logs = record(true);
    ASSERT_EQ(logs->owned_directory.parent_path(), spool);
    EXPECT_FALSE(std::filesystem::exists(job / "events.log"));
    ASSERT_TRUE(std::filesystem::remove(job));
    lemo::drain_logging();
    std::string event;
    std::ifstream input(logs->owned_directory / "events.log");
    ASSERT_TRUE(std::getline(input, event));
    EXPECT_EQ(event, "accepted event");
    input.close();
    ASSERT_TRUE(lemo::retire_log_files({logs->events}, logs->owned_directory));
    lemo::drain_logging();
    EXPECT_FALSE(std::filesystem::exists(logs->owned_directory));
    EXPECT_EQ(logs->events.tail(32768), "accepted event\n");
}

TEST_F(CoordinatorJobDiagnostics, QueryExposesTheSameEventFile) {
    const auto logs = record(false);
    ASSERT_EQ(logs->owned_directory.parent_path(), spool);
    EXPECT_TRUE(std::filesystem::equivalent(job / "events.log", logs->owned_directory / "events.log"));
    ASSERT_TRUE(lemo::retire_log_files({logs->events}, logs->owned_directory));
    lemo::drain_logging();
    EXPECT_FALSE(std::filesystem::exists(logs->owned_directory));
    std::string event;
    std::ifstream input(job / "events.log");
    ASSERT_TRUE(std::getline(input, event));
    EXPECT_EQ(event, "accepted event");
}

TEST_F(CoordinatorJobDiagnostics, PreparationFallsBackWhenSpoolIsUnavailable) {
    std::ofstream blocker(spool);
    blocker.close();
    ASSERT_TRUE(blocker);
    const auto logs = record(true);
    EXPECT_TRUE(logs->owned_directory.empty());
    lemo::drain_logging();
    EXPECT_TRUE(std::filesystem::is_regular_file(spool));
    std::ifstream input(job / "events.log");
    std::string event;
    ASSERT_TRUE(std::getline(input, event));
    EXPECT_EQ(event, "accepted event");
    EXPECT_EQ(logs->events.tail(32768), "accepted event\n");
}
} // namespace

static int run_contract_scenario(int argc, char **argv) {
    const auto root = std::filesystem::temp_directory_path() /
        ("lemo-coordinator-admission-" + std::to_string(getpid()));
    struct Cleanup {
        std::filesystem::path path;
        ~Cleanup() { std::error_code error; std::filesystem::remove_all(path, error); }
    } cleanup{root};
    try {
        if (argc != 2) throw std::runtime_error("expected coordinator admission case");
        const std::string name = argv[1];
        if (name == "shared-domain") {
            auto scheduler = std::make_shared<lemo::TaskSchedulerImpl>();
            auto domain = std::make_shared<lemo::SqlExecutionDomain>();
            auto hooks = empty_cluster_hooks();
            lemo::NetworkCoordinator owner(root / "owner", {}, hooks, scheduler, {}, {}, domain);
            const auto rejects_domain = [&](const std::string &job) {
                bool rejected = false;
                try {
                    lemo::NetworkCoordinator other(root / job, {}, hooks, scheduler, {}, {}, domain);
                } catch (const std::exception &error) {
                    rejected = std::string(error.what()).find(
                        "SQL execution domain is closed or already running a Job") != std::string::npos;
                }
                if (!rejected || std::filesystem::exists(root / job))
                    throw std::runtime_error("shared execution domain accepted another Job");
            };
            rejects_domain("concurrent");
            owner.finish_shared_execution();
            owner.finish_shared_execution();
            rejects_domain("after-close");
            std::cout << "PASS shared-domain\n";
            return 0;
        }
        std::shared_ptr<lemo::TaskSchedulerImpl> scheduler;
        std::string expected;
        if (name == "missing-owner") expected = "master scheduler owner required";
        else if (name == "missing-hooks") {
            scheduler = std::make_shared<lemo::TaskSchedulerImpl>();
            expected = "incomplete scheduling hooks";
        } else throw std::runtime_error("unknown coordinator admission case");
        bool rejected = false;
        try {
            lemo::NetworkCoordinator coordinator(root / "job", {}, {}, scheduler);
        } catch (const std::exception &error) {
            rejected = std::string(error.what()).find(expected) != std::string::npos;
        }
        if (!rejected || std::filesystem::exists(root))
            throw std::runtime_error("coordinator admission failed after creating owned artifacts");
        std::cout << "PASS " << name << '\n';
    } catch (const std::exception &error) {
        std::cerr << error.what() << '\n';
        return 1;
    }
    return 0;
}

TEST(CoordinatorAdmissionTest, missing_hooks) {
    char program[] = "coordinator_admission_test";
    char scenario[] = "missing-hooks";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(CoordinatorAdmissionTest, missing_owner) {
    char program[] = "coordinator_admission_test";
    char scenario[] = "missing-owner";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

TEST(CoordinatorAdmissionTest, shared_domain) {
    char program[] = "coordinator_admission_test";
    char scenario[] = "shared-domain";
    char *arguments[] = {program, scenario, nullptr};
    ASSERT_EQ(run_contract_scenario(2, arguments), 0);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
