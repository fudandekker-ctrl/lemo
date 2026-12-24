#include "gtest_runner.hpp"
#include "lemo/result/cursor.hpp"
#include "lemo/protocol/result_wire.hpp"
#include "lemo/transport/endpoint.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <future>
#include <memory>
#include <new>
#include <optional>
#include <string>
#include <vector>

namespace {
using namespace lemo;
using Batch = std::shared_ptr<const wire::ResultBatch>;
ResultDescriptor descriptor() {
    return {"cursor-contract", {{1, "left", {LogicalTypeId::Varchar}, true},
        {2, "right", {LogicalTypeId::Varchar}, true}}, {2, 512}};
}
std::shared_ptr<wire::ResultBatch> batch(uint64_t sequence, bool end = false) {
    ResultBatch value; value.sequence = sequence; value.columns = 2; value.end = end;
    value.rows = {{std::nullopt, std::string{}}, {std::string("a\0b", 3), std::string("text")}};
    return std::make_shared<wire::ResultBatch>(protobuf::to_wire(value));
}
void expect_error(const std::function<void()> &action, const std::string &state,
                  const std::optional<std::string> &message = std::nullopt) {
    try { action(); FAIL() << "fetch error was accepted"; }
    catch (const ResultFetchError &error) {
        EXPECT_EQ(error.sqlstate, state);
        if (message) EXPECT_EQ(std::string(error.what()), *message);
    }
}

TEST(ResultCursorContract, SequenceRejectionsDoNotReadAndLaterValidSequencesStillWork) {
    std::vector<uint64_t> fetched;
    ResultCursor cursor(descriptor(), [&](uint64_t sequence, const CancellationContext &) -> Batch {
        fetched.push_back(sequence); return batch(sequence);
    }, [] {});
    EXPECT_THROW(cursor.fetch_batch_shared(1), std::runtime_error);
    EXPECT_THROW(cursor.fetch_batch_shared(UINT64_MAX), std::runtime_error);
    EXPECT_TRUE(fetched.empty());
    const auto first = cursor.fetch_batch_shared(0);
    EXPECT_THROW(cursor.fetch_batch_shared(2), std::runtime_error);
    EXPECT_EQ(cursor.fetch_batch_shared(0), first);
    const auto second = cursor.fetch_batch_shared(1);
    EXPECT_THROW(cursor.fetch_batch_shared(0), std::runtime_error);
    EXPECT_EQ(cursor.fetch_batch_shared(1), second);
    EXPECT_EQ(fetched, (std::vector<uint64_t>{0, 1}));
    EXPECT_FALSE(cursor.closed());
}

TEST(ResultCursorContract, ReplayPreservesNullEmptyAndEmbeddedNulWithoutReadingAgain) {
    unsigned reads = 0;
    ResultCursor cursor(descriptor(), [&](uint64_t sequence, const CancellationContext &) -> Batch {
        ++reads; return batch(sequence, true);
    }, [] {});
    const auto response = cursor.fetch_batch_shared(0);
    ASSERT_NE(response, nullptr);
    ASSERT_EQ(response->rows_size(), 2);
    EXPECT_FALSE(response->rows(0).cells(0).has_value());
    EXPECT_TRUE(response->rows(0).cells(1).has_value());
    EXPECT_EQ(response->rows(0).cells(1).value(), "");
    EXPECT_EQ(response->rows(1).cells(0).value(), std::string("a\0b", 3));
    EXPECT_EQ(response->rows(1).cells(1).value(), "text");
    EXPECT_TRUE(response->end());
    EXPECT_EQ(cursor.fetch_batch_shared(0), response);
    EXPECT_THROW(cursor.fetch_batch_shared(1), std::runtime_error);
    EXPECT_EQ(cursor.fetch_batch_shared(0), response);
    EXPECT_EQ(reads, 1u);
}

TEST(ResultCursorContract, EmptyEofCanReplayUntilCloseAndOwnerClosesOnlyOnce) {
    unsigned reads = 0, closes = 0;
    {
        ResultCursor cursor(descriptor(), [&](uint64_t sequence, const CancellationContext &) -> Batch {
            ++reads; auto result = batch(sequence, true); result->clear_rows(); return result;
        }, [&] { ++closes; });
        const auto eof = cursor.fetch_batch_shared(0);
        ASSERT_NE(eof, nullptr);
        EXPECT_TRUE(eof->end()); EXPECT_EQ(eof->rows_size(), 0);
        EXPECT_EQ(cursor.fetch_batch_shared(0), eof);
        EXPECT_THROW(cursor.fetch_batch_shared(1), std::runtime_error);
        EXPECT_EQ(reads, 1u);
        EXPECT_EQ(closes, 0u);
        cursor.close(); cursor.close();
        EXPECT_TRUE(cursor.closed());
        EXPECT_THROW(cursor.fetch_batch_shared(0), Cancelled);
        EXPECT_EQ(closes, 1u);
    }
    EXPECT_EQ(closes, 1u);
}

TEST(ResultCursorContract, ExternalBatchOwnerSurvivesAdvancementCloseAndCursorDestruction) {
    Batch retained;
    unsigned reads = 0, closes = 0;
    {
        ResultCursor cursor(descriptor(), [&](uint64_t sequence, const CancellationContext &) -> Batch {
            ++reads; return batch(sequence, sequence == 1);
        }, [&] { ++closes; });
        retained = cursor.fetch_batch_shared(0);
        const auto next = cursor.fetch_batch_shared(1);
        EXPECT_NE(next, retained);
        EXPECT_EQ(next->sequence(), 1u);
        cursor.close();
        EXPECT_EQ(retained->sequence(), 0u);
        EXPECT_EQ(retained->rows(1).cells(0).value(), std::string("a\0b", 3));
    }
    EXPECT_EQ(reads, 2u); EXPECT_EQ(closes, 1u);
    ASSERT_NE(retained, nullptr);
    EXPECT_FALSE(retained->end());
    EXPECT_EQ(retained->rows(0).cells(1).value(), "");
}

TEST(ResultCursorContract, MalformedRemoteBatchesAreMemoizedWithoutAdvancingOrRefetching) {
    for (unsigned mode = 0; mode < 7; ++mode) {
        SCOPED_TRACE(mode);
        unsigned reads = 0;
        ResultCursor cursor(descriptor(), [&](uint64_t sequence, const CancellationContext &) -> Batch {
            ++reads; auto result = batch(sequence, true);
            if (mode == 0) return {};
            if (mode == 1) result->set_sequence(sequence + 1);
            if (mode == 2) result->set_columns(3);
            if (mode == 3) result->mutable_rows(0)->mutable_cells()->RemoveLast();
            if (mode == 4) *result->add_rows() = result->rows(0);
            if (mode == 5) result->mutable_rows(0)->mutable_cells(0)->set_value(std::string(600, 'x'));
            if (mode == 6) { result->clear_rows(); result->set_end(false); }
            return result;
        }, [] {});
        expect_error([&] { cursor.fetch_batch_shared(0); }, "XX000");
        expect_error([&] { cursor.fetch_batch_shared(0); }, "XX000");
        EXPECT_THROW(cursor.fetch_batch_shared(1), std::runtime_error);
        expect_error([&] { cursor.fetch_batch_shared(0); }, "XX000");
        EXPECT_EQ(reads, 1u);
        EXPECT_FALSE(cursor.closed());
    }
}

TEST(ResultCursorContract, FailureOnNextSequenceKeepsLastReplyAndOriginalSqlstate) {
    unsigned reads = 0;
    ResultCursor cursor(descriptor(), [&](uint64_t sequence, const CancellationContext &) -> Batch {
        ++reads;
        if (sequence == 1) throw ResultFetchError("22012", "division by zero");
        return batch(sequence);
    }, [] {});
    const auto first = cursor.fetch_batch_shared(0);
    expect_error([&] { cursor.fetch_batch_shared(1); }, "22012", "division by zero");
    EXPECT_EQ(cursor.fetch_batch_shared(0), first);
    EXPECT_THROW(cursor.fetch_batch_shared(2), std::runtime_error);
    expect_error([&] { cursor.fetch_batch_shared(1); }, "22012", "division by zero");
    EXPECT_EQ(cursor.fetch_batch_shared(0), first);
    EXPECT_EQ(reads, 2u);
}

TEST(ResultCursorContract, TypedFailureRetainsEmptyMessageAndBoundsLongMessageOnReplay) {
    for (const std::string message : {std::string{}, std::string(5000, 'x')}) {
        unsigned reads = 0;
        ResultCursor cursor(descriptor(), [&](uint64_t, const CancellationContext &) -> Batch {
            ++reads; throw ResultFetchError("08006", message);
        }, [] {});
        const auto expected = message.empty() ? std::string{} : std::string(4096, 'x');
        expect_error([&] { cursor.fetch_batch_shared(0); }, "08006", expected);
        expect_error([&] { cursor.fetch_batch_shared(0); }, "08006", expected);
        EXPECT_EQ(reads, 1u);
    }
}

TEST(ResultCursorContract, BackendExceptionCategoriesKeepTheirMappedSqlstateOnReplay) {
    struct Failure {
        const char *name;
        std::function<void()> raise;
        const char *state;
        std::optional<std::string> message;
    };
    const std::vector<Failure> failures{
        {"network", [] { throw NetworkError("transport failed"); }, "08006", "transport failed"},
        {"allocation", [] { throw std::bad_alloc(); }, "53200", std::nullopt},
        {"unsupported", [] { throw std::invalid_argument("unsupported batch"); }, "0A000", "unsupported batch"},
        {"internal", [] { throw std::runtime_error("backend failed"); }, "XX000", "backend failed"}
    };
    for (const auto &failure : failures) {
        SCOPED_TRACE(failure.name);
        unsigned reads = 0;
        ResultCursor cursor(descriptor(), [&](uint64_t, const CancellationContext &) -> Batch {
            ++reads; failure.raise(); return {};
        }, [] {});
        expect_error([&] { cursor.fetch_batch_shared(0); }, failure.state, failure.message);
        expect_error([&] { cursor.fetch_batch_shared(0); }, failure.state, failure.message);
        EXPECT_EQ(reads, 1u);
    }
}

TEST(ResultCursorContract, CloseBeforeFirstFetchNeverReadsAndDestructorDoesNotCloseOwnerAgain) {
    unsigned reads = 0, closes = 0;
    {
        ResultCursor cursor(descriptor(), [&](uint64_t sequence, const CancellationContext &) -> Batch {
            ++reads; return batch(sequence, true);
        }, [&] { ++closes; });
        cursor.close(); cursor.close();
        EXPECT_TRUE(cursor.closed());
        EXPECT_THROW(cursor.fetch_batch_shared(0), Cancelled);
        EXPECT_EQ(reads, 0u); EXPECT_EQ(closes, 1u);
    }
    EXPECT_EQ(closes, 1u);
}

TEST(ResultCursorContract, FailedOwnerCloseCanRetryWithoutReopeningOrReading) {
    unsigned reads = 0, closes = 0;
    {
        ResultCursor cursor(descriptor(), [&](uint64_t sequence, const CancellationContext &) -> Batch {
            ++reads; return batch(sequence, true);
        }, [&] { if (++closes == 1) throw std::runtime_error("temporary close failure"); });
        EXPECT_THROW(cursor.close(), std::runtime_error);
        EXPECT_FALSE(cursor.closed());
        EXPECT_THROW(cursor.fetch_batch_shared(0), Cancelled);
        EXPECT_EQ(reads, 0u);
        EXPECT_NO_THROW(cursor.close());
        EXPECT_TRUE(cursor.closed());
        cursor.close(); EXPECT_EQ(closes, 2u);
    }
    EXPECT_EQ(closes, 2u);
}

TEST(ResultCursorContract, DescriptorValidationRejectsBeforeCallbacksAndValidDescriptorIsOwned) {
    unsigned reads = 0, closes = 0;
    for (unsigned mode = 0; mode < 5; ++mode) {
        SCOPED_TRACE(mode);
        auto invalid = descriptor();
        if (mode == 0) invalid.token = "../invalid";
        if (mode == 1) invalid.schema.clear();
        if (mode == 2) invalid.limits.rows = 0;
        if (mode == 3) invalid.limits.bytes = 255;
        if (mode == 4) invalid.limits.bytes = 1024 * 1024 + 1;
        EXPECT_THROW((ResultCursor(invalid,
            [&](uint64_t sequence, const CancellationContext &) -> Batch { ++reads; return batch(sequence, true); },
            [&] { ++closes; })), std::exception);
        EXPECT_EQ(reads, 0u); EXPECT_EQ(closes, 0u);
    }
    auto caller = descriptor();
    ResultCursor valid(caller, [](uint64_t sequence, const CancellationContext &) -> Batch {
        return batch(sequence, true);
    }, [&] { ++closes; });
    caller.token = "changed"; caller.schema[0].name = "changed"; caller.limits.rows = 1;
    EXPECT_EQ(valid.descriptor().token, "cursor-contract");
    EXPECT_EQ(valid.descriptor().schema[0].name, "left");
    EXPECT_EQ(valid.descriptor().limits.rows, 2u);
    EXPECT_NE(valid.fetch_batch_shared(0), nullptr);
    valid.close(); EXPECT_EQ(closes, 1u);
}

TEST(ResultCursorContract, CloseCancelsInFlightFetchAndRejectsEvenALateValidBatch) {
    using namespace std::chrono_literals;
    std::mutex mutex;
    std::condition_variable changed;
    bool cancelled = false;
    std::promise<void> entered;
    auto started = entered.get_future();
    unsigned closes = 0;
    ResultCursor cursor(descriptor(), [&](uint64_t sequence, const CancellationContext &context) -> Batch {
        auto subscription = context.subscribe([&] {
            std::lock_guard<std::mutex> lock(mutex); cancelled = true; changed.notify_all();
        });
        std::unique_lock<std::mutex> lock(mutex);
        entered.set_value();
        if (!changed.wait_for(lock, 2s, [&] { return cancelled; }))
            throw std::runtime_error("test cancellation notification timed out");
        lock.unlock();
        return batch(sequence, true); // The collaborator deliberately replies after cancellation.
    }, [&] { ++closes; });
    auto read = std::async(std::launch::async, [&] {
        try { (void)cursor.fetch_batch_shared(0); return false; }
        catch (const Cancelled &) { return true; }
    });
    ASSERT_EQ(started.wait_for(2s), std::future_status::ready);
    cursor.close();
    EXPECT_TRUE(read.get());
    EXPECT_TRUE(cursor.closed());
    EXPECT_EQ(closes, 1u);
    EXPECT_THROW(cursor.fetch_batch_shared(0), Cancelled);
}

TEST(ResultCursorContract, RemoteEnvelopeAcceptsExactByteBudgetAndRejectsOneByteLess) {
    auto response = batch(0, true); response->clear_rows();
    auto *row = response->add_rows(); row->add_cells()->set_value(std::string(240, 'x')); row->add_cells();
    // The protocol contract reserves 32 bytes beyond the protobuf batch itself.
    const auto bytes = static_cast<uint32_t>(response->ByteSizeLong() + 32);
    ASSERT_GT(bytes, 256u);
    auto exact = descriptor(); exact.limits.bytes = bytes;
    ResultCursor accepted(exact, [&](uint64_t, const CancellationContext &) -> Batch { return response; }, [] {});
    EXPECT_EQ(accepted.fetch_batch_shared(0), response);
    exact.limits.bytes = bytes - 1;
    unsigned reads = 0;
    ResultCursor rejected(exact, [&](uint64_t, const CancellationContext &) -> Batch { ++reads; return response; }, [] {});
    expect_error([&] { rejected.fetch_batch_shared(0); }, "XX000");
    expect_error([&] { rejected.fetch_batch_shared(0); }, "XX000");
    EXPECT_EQ(reads, 1u);
}
} // namespace

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
