#include "gtest_runner.hpp"
#include "../src/query/result_retention.hpp"
#include "../src/query/remote_result_handoff.hpp"
#include <algorithm>

namespace {
using Batch = lemo::master_detail::ResultRetentionBatch;
using namespace std::chrono_literals;
using Handoff = lemo::master_detail::RemoteResultHandoff;

lemo::DeliveredQueryResult remote_delivery() {
    lemo::DeliveredQueryResult result;
    result.bytes = 150;
    result.sha256 = std::string(64, 'a');
    result.remote_files = {
        {{"query", 1, 0, 0}, 0, {"host", 1001}, "first", "key-a", 13, std::string(64, 'b'), "worker-a"},
        {{"query", 1, 1, 1}, 0, {"host", 1002}, "second", "key-b", 17, std::string(64, 'c'), "worker-b"},
        {{"query", 1, 2, 0}, 0, {"host", 1001}, "first", "key-c", 19, std::string(64, 'd'), "worker-a"}
    };
    return result;
}

TEST(ResultRetentionContracts, ReselectionPreservesSiblingHoldsAndRetiresOnlySupersededKeys) {
    auto attempts = remote_delivery().remote_files;
    auto selected = attempts;
    std::reverse(selected.begin(), selected.end());
    selected[1].incarnation = "replacement";
    selected[2].key = "key-a-retry"; // Same owner as the surviving key-c.
    std::vector<std::string> releases;
    auto registered = lemo::master_detail::reconcile_result_holds(attempts, selected,
        [&](const auto &file) {
            releases.push_back(file.incarnation + "/" + file.key);
            if (file.key == "key-a") throw lemo::NetworkError("release reply lost");
        });
    EXPECT_EQ(releases, (std::vector<std::string>{"first/key-a", "second/key-b"}));
    EXPECT_EQ(registered, (std::vector<bool>{true, false, false}));
    ASSERT_EQ(attempts.size(), 1u);
    EXPECT_EQ(attempts.front().key, "key-c");

    // Another interruption before key-a-retry launches must leave both
    // the surviving hold and the new unknown reply available for cleanup.
    attempts.push_back(selected[1]);
    registered = lemo::master_detail::reconcile_result_holds(attempts, selected,
        [](const auto &) { ADD_FAILURE() << "released a selected hold"; });
    EXPECT_EQ(registered, (std::vector<bool>{true, true, false}));
    EXPECT_EQ(attempts.size(), 2u);
}

TEST(ResultRetentionContracts, UnpublishedHoldsRemainWithCoordinatorOnCancellation) {
    const auto result = remote_delivery();
    Handoff handoff([](const auto &) { ADD_FAILURE() << "duplicate pre-publication cleanup"; return true; },
        [](const auto &, const char *) { ADD_FAILURE(); });
    handoff.prepare("query", {result.bytes, result.sha256}, result.remote_files);
    EXPECT_FALSE(handoff.published());
    EXPECT_THROW(handoff.verify("query", result), std::runtime_error);
}

TEST(ResultRetentionContracts, RemoteCleanupPreservesFirstErrorAndAttemptsRemainingKeysOnce) {
    auto result = remote_delivery();
    std::vector<std::string> attempts, reports;
    const auto original = std::make_exception_ptr(std::runtime_error("action failed"));
    try {
        Handoff handoff([&](const lemo::RemoteResultFile &file) {
            attempts.push_back(file.owner.str() + "/" + file.incarnation + "/" + file.key);
            if (file.key == "key-b") throw lemo::NetworkError("release reply lost");
            return file.key != "key-a";
        }, [&](const auto &file, const char *reason) {
            reports.push_back(file.key + "/" + reason);
            if (file.key == "key-a") throw std::runtime_error("diagnostics unavailable");
        });
        handoff.prepare("query", {result.bytes, result.sha256}, result.remote_files);
        handoff.publish();
        result.remote_files.clear(); // A throwing action can consume the entire delivery.
        std::rethrow_exception(original);
    } catch (...) {
        EXPECT_EQ(std::current_exception(), original);
    }
    EXPECT_EQ(attempts, (std::vector<std::string>{"host:1001/first/key-a", "host:1002/second/key-b",
        "host:1001/first/key-c"}));
    EXPECT_EQ(reports, (std::vector<std::string>{"key-a/result still draining", "key-b/release reply lost"}));
}

TEST(ResultRetentionContracts, RejectedActionDescriptorCannotRedirectFailureCleanup) {
    const auto result = remote_delivery();
    std::vector<std::string> releases;
    {
        Handoff handoff([&](const auto &file) { releases.push_back(file.key); return true; },
            [](const auto &, const char *) { ADD_FAILURE(); });
        handoff.prepare("query", {result.bytes, result.sha256}, result.remote_files);
        handoff.publish();
        EXPECT_THROW(handoff.verify("another-query", result), std::runtime_error);
        auto changed = result;
        changed.remote_files[0].key = "other-result";
        EXPECT_THROW(handoff.verify("query", changed), std::runtime_error);
        changed = result;
        changed.remote_files[0].incarnation = "replacement";
        EXPECT_THROW(handoff.verify("query", changed), std::runtime_error);
        changed = result;
        ++changed.remote_files[1].identity.attempt_id;
        EXPECT_THROW(handoff.verify("query", changed), std::runtime_error);
        changed = result;
        std::swap(changed.remote_files[0], changed.remote_files[1]);
        EXPECT_THROW(handoff.verify("query", changed), std::runtime_error);
        changed = result;
        changed.sha256.front() = 'e';
        EXPECT_THROW(handoff.verify("query", changed), std::runtime_error);
        std::vector<lemo::RemoteResultFile> destination;
        EXPECT_THROW(handoff.adopt("query", destination), std::logic_error);
        EXPECT_TRUE(destination.empty());
    }
    EXPECT_EQ(releases, (std::vector<std::string>{"key-a", "key-b", "key-c"}));
}

TEST(ResultRetentionContracts, VerifiedFilesStayProtectedUntilTheMatchingServiceRecordAdoptsThem) {
    const auto result = remote_delivery();
    std::vector<std::string> releases;
    {
        Handoff handoff([&](const auto &file) { releases.push_back(file.key); return true; },
            [](const auto &, const char *) { ADD_FAILURE(); });
        handoff.prepare("query", {result.bytes, result.sha256}, result.remote_files);
        handoff.publish();
        handoff.verify("query", result);
        std::vector<lemo::RemoteResultFile> destination;
        EXPECT_THROW(handoff.adopt("wrong-query", destination), std::logic_error);
        EXPECT_TRUE(destination.empty());
        destination.push_back(result.remote_files.back());
        EXPECT_THROW(handoff.adopt("query", destination), std::logic_error);
        ASSERT_EQ(destination.size(), 1u);
        EXPECT_EQ(destination.front().key, "key-c");
    }
    EXPECT_EQ(releases, (std::vector<std::string>{"key-a", "key-b", "key-c"}));
}

TEST(ResultRetentionContracts, ServiceAdoptionDisarmsRemoteCleanupBeforeArchiveFailure) {
    const auto result = remote_delivery();
    std::vector<lemo::RemoteResultFile> registered;
    try {
        Handoff handoff([](const auto &) { ADD_FAILURE() << "released adopted result"; return true; },
            [](const auto &, const char *) { ADD_FAILURE(); });
        handoff.prepare("query", {result.bytes, result.sha256}, result.remote_files);
        handoff.publish();
        handoff.verify("query", result);
        handoff.adopt("query", registered);
        std::vector<lemo::RemoteResultFile> duplicate;
        EXPECT_THROW(handoff.adopt("query", duplicate), std::logic_error);
        EXPECT_TRUE(duplicate.empty());
        throw std::runtime_error("archive commit unknown");
    } catch (const std::runtime_error &error) {
        EXPECT_STREQ(error.what(), "archive commit unknown");
    }
    ASSERT_EQ(registered.size(), 3u);
    EXPECT_EQ(registered[0].key, "key-a");
    EXPECT_EQ(registered[1].key, "key-b");
    EXPECT_EQ(registered[2].key, "key-c");
}

TEST(ResultRetentionContracts, SealedEmptyPublicationNeverIssuesLeaseRelease) {
    Handoff handoff([](const auto &) { ADD_FAILURE(); return true; },
        [](const auto &, const char *) { ADD_FAILURE(); });
    auto empty = remote_delivery();
    empty.remote_files.clear();
    handoff.prepare("query", {empty.bytes, empty.sha256}, {});
    handoff.publish();
    EXPECT_THROW(handoff.verify("query", empty), std::runtime_error);
    empty.sealed_empty = true;
    handoff.verify("query", empty);
    std::vector<lemo::RemoteResultFile> destination;
    handoff.adopt("query", destination);
    EXPECT_TRUE(destination.empty());
}

TEST(ResultRetentionContracts, RetentionRejectsInvalidWindowsAndCompletesEmptyDomain) {
    EXPECT_THROW((Batch({}, 0, 1h)), std::invalid_argument);
    EXPECT_THROW((Batch({}, 5, 1h)), std::invalid_argument);
    EXPECT_THROW((Batch({}, 1, 0ms)), std::invalid_argument);
    EXPECT_THROW((Batch({}, 1, -1ms)), std::invalid_argument);
    Batch empty({}, 1, 1h);
    unsigned attempts = 0, launches = 0;
    const auto failure = empty.run({}, [&](size_t) { ++attempts; },
        [&](size_t, bool, const lemo::CancellationContext &, std::function<void()>) -> std::future<std::string> {
            ++launches; throw std::logic_error("empty retention must not launch");
        });
    EXPECT_FALSE(failure); EXPECT_EQ(attempts, 0U); EXPECT_EQ(launches, 0U);
}
TEST(ResultRetentionContracts, RetentionRecordsAttemptsBeforeLaunchAndRenewsEveryHeldKey) {
    Batch batch({"a", "a", "b", "b", "c"}, 2, 24h);
    std::vector<size_t> attempted;
    std::vector<unsigned> retained(5), renewed(5);
    const auto failure = batch.run({}, [&](size_t index) { attempted.push_back(index); },
        [&](size_t index, bool renewal, const lemo::CancellationContext &, std::function<void()> completed) {
            EXPECT_NE(std::find(attempted.begin(), attempted.end(), index), attempted.end());
            if (renewal) { EXPECT_EQ(retained[index], 1U); ++renewed[index]; }
            else { EXPECT_EQ(retained[index], 0U); ++retained[index]; }
            std::promise<std::string> result; auto reply = result.get_future();
            result.set_value("held-key"); completed(); return reply;
        });
    EXPECT_FALSE(failure);
    ASSERT_EQ(attempted.size(), 5U);
    EXPECT_EQ(attempted[0], 0U); EXPECT_EQ(attempted[1], 2U);
    EXPECT_LT(std::find(attempted.begin(), attempted.end(), 4), std::find(attempted.begin(), attempted.end(), 1));
    for (size_t index = 0; index < 5; ++index) {
        EXPECT_EQ(std::count(attempted.begin(), attempted.end(), index), 1);
        EXPECT_EQ(retained[index], 1U); EXPECT_EQ(renewed[index], 1U);
    }
}
TEST(ResultRetentionContracts, FirstFailedReplyFencesAdmissionAfterExactlyOneWindowOfDistinctOwners) {
    for (const unsigned window : {1u, 2u, 3u, 4u}) {
        SCOPED_TRACE(window);
        Batch batch({"a", "a", "b", "c", "d", "e"}, window, 1h);
        std::vector<size_t> attempts, launches;
        // The owner consumes replies only after filling the initial window.
        // The first failure prevents admitting the next owner or reusing "a".
        const auto failure = batch.run({}, [&](size_t index) { attempts.push_back(index); },
            [&](size_t index, bool renewal, const lemo::CancellationContext &, std::function<void()> completed) {
                EXPECT_FALSE(renewal);
                launches.push_back(index);
                std::promise<std::string> result;
                auto reply = result.get_future();
                if (index == 0) result.set_exception(std::make_exception_ptr(std::runtime_error("hold failed")));
                else result.set_value("held");
                completed();
                return reply;
            });
        ASSERT_TRUE(failure);
        EXPECT_EQ(failure->index, 0u);
        const std::vector<size_t> order{0, 2, 3, 4};
        EXPECT_EQ(launches, (std::vector<size_t>{order.begin(), order.begin() + window}));
        EXPECT_EQ(attempts, launches);
    }
}
TEST(ResultRetentionContracts, RetentionPreservesFailingIndexAndOriginalReplyException) {
    Batch batch({"a", "b", "c"}, 2, 24h);
    struct Failure { std::shared_ptr<const int> identity; };
    const auto identity = std::make_shared<const int>(7);
    const auto original = std::make_exception_ptr(Failure{identity});
    std::vector<size_t> attempted, launched;
    const auto failure = batch.run({}, [&](size_t index) { attempted.push_back(index); },
        [&](size_t index, bool renewal, const lemo::CancellationContext &, std::function<void()> completed) {
            EXPECT_FALSE(renewal); launched.push_back(index);
            std::promise<std::string> result; auto reply = result.get_future();
            if (index == 1) result.set_exception(original); else result.set_value("held");
            completed(); return reply;
        });
    ASSERT_TRUE(failure); EXPECT_EQ(failure->index, 1U); EXPECT_EQ(failure->error, original);
    EXPECT_EQ(attempted, (std::vector<size_t>{0, 1})); EXPECT_EQ(launched, attempted);
    try { std::rethrow_exception(failure->error); FAIL() << "missing original reply failure"; }
    catch (const Failure &error) { EXPECT_EQ(error.identity, identity); }
}
TEST(ResultRetentionContracts, RetentionRefusesMissingReplyAndPreCancelledRequests) {
    {
        Batch batch({"a"}, 1, 24h); unsigned attempts = 0;
        const auto failure = batch.run({}, [&](size_t) { ++attempts; },
            [](size_t, bool, const lemo::CancellationContext &, std::function<void()>) { return std::future<std::string>{}; });
        ASSERT_TRUE(failure); EXPECT_EQ(failure->index, 0U); EXPECT_EQ(attempts, 1U);
        try { std::rethrow_exception(failure->error); FAIL() << "expected missing reply refusal"; }
        catch (const std::logic_error &error) { EXPECT_EQ(std::string(error.what()), "result retention returned no reply"); }
    }
    {
        Batch batch({"a"}, 1, 24h); lemo::CancellationSource stop; stop.cancel();
        unsigned attempts = 0, launches = 0;
        const auto failure = batch.run(lemo::CancellationContext{}.with(stop.token()), [&](size_t) { ++attempts; },
            [&](size_t, bool, const lemo::CancellationContext &, std::function<void()>) -> std::future<std::string> {
                ++launches; throw std::logic_error("cancelled retention must not launch");
            });
        ASSERT_TRUE(failure); EXPECT_EQ(attempts, 0U); EXPECT_EQ(launches, 0U);
        EXPECT_THROW(std::rethrow_exception(failure->error), lemo::Cancelled);
    }
}
}
