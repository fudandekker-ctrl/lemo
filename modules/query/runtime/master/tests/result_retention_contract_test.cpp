#include "gtest_runner.hpp"
#include "../src/query/result_retention.hpp"
#include <algorithm>

namespace {
using Batch = lemo::master_detail::ResultRetentionBatch;
using namespace std::chrono_literals;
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
