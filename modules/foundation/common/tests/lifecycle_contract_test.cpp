#include "foundation_fixture.hpp"
#include "lemo/common/cancellation.hpp"
#include "lemo/common/async_log.hpp"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/common/rpc_trace.hpp"
#include <future>
#include <atomic>
#include <thread>
#include "lemo/common/environment.hpp"
namespace {
struct ReleasePromise { std::promise<void> &value; ~ReleasePromise() { try { value.set_value(); } catch (...) {} } };
TEST(FoundationCancellation, RevocationDrainsInFlightCallbackAndLateSubscribeFiresOnce) {
    lemo::CancellationSource source; std::promise<void> entered, release; auto gate = release.get_future().share();
    std::atomic<unsigned> calls{0}; auto subscription = source.token().subscribe([&] { ++calls; entered.set_value(); gate.wait(); });
    auto cancelling = std::async(std::launch::async, [&] { source.cancel(); }); ReleasePromise guard{release};
    ASSERT_EQ(entered.get_future().wait_for(std::chrono::seconds(2)), std::future_status::ready);
    std::promise<void> revoking;
    auto revoke = std::async(std::launch::async, [&] { revoking.set_value(); subscription.reset(); });
    revoking.get_future().wait();
    EXPECT_EQ(revoke.wait_for(std::chrono::milliseconds(25)), std::future_status::timeout);
    release.set_value(); cancelling.get(); revoke.get(); source.cancel();
    EXPECT_EQ(calls, 1u);
    auto late = source.token().subscribe([&] { ++calls; });
    EXPECT_EQ(calls, 2u); late.reset(); source.cancel();
    EXPECT_EQ(calls, 2u);
}
TEST(FoundationCancellation, CombinedContextPrioritizesTokensAndSubscriptionsCanBeRevoked) {
    lemo::CancellationSource first, second; unsigned checks = 0, wakes = 0;
    const auto context = lemo::CancellationContext([&] { ++checks; }).with(first.token()).with(second.token());
    context();
    EXPECT_EQ(checks, 1u); auto subscription = context.subscribe([&] { ++wakes; });
    second.cancel();
    EXPECT_EQ(wakes, 1u);
    EXPECT_THROW(context(), lemo::Cancelled);
    EXPECT_EQ(checks, 1u);
    subscription.reset(); first.cancel();
    EXPECT_EQ(wakes, 1u);
}
TEST(FoundationCancellation, NotificationBeforeWaitAndNotifierOutlivesEventFacade) {
    lemo::CancellationEvent event; std::mutex mutex; const auto version = event.version(); event.notify_all();
    std::unique_lock<std::mutex> lock(mutex); event.wait(lock, version);
    EXPECT_TRUE(lock.owns_lock());
    event.wait_until(lock, std::chrono::steady_clock::now());
    EXPECT_TRUE(lock.owns_lock());
    std::function<void()> wake; { lemo::CancellationEvent temporary; wake = temporary.notifier(); }
    EXPECT_NO_THROW(wake());
}
TEST(FoundationLogging, InFlightRecordsRemainChargedAndThrowingSinkDoesNotPoisonQueue) {
    lemo::AsyncLogQueue queue({1, 4}); std::promise<void> entered, release; auto gate = release.get_future().share();
    ReleasePromise guard{release};
    ASSERT_TRUE(queue.submit(4, [&] { entered.set_value(); gate.wait(); throw std::runtime_error("sink failure"); }));
    ASSERT_EQ(entered.get_future().wait_for(std::chrono::seconds(2)), std::future_status::ready);
    EXPECT_FALSE(queue.submit(1, [] {})); auto status = queue.status();
    EXPECT_EQ(status.pending_records, 1u);
    EXPECT_EQ(status.pending_bytes, 4u);
    release.set_value(); queue.drain(); status = queue.status();
    EXPECT_EQ(status.write_failures, 1u);
    EXPECT_EQ(status.pending_records, 0u);
    EXPECT_EQ(status.pending_bytes, 0u);
    unsigned written = 0;
    EXPECT_TRUE(queue.submit(4, [&] { ++written; })); queue.drain();
    EXPECT_EQ(written, 1u);
    EXPECT_EQ(queue.status().accepted, 2u);
    EXPECT_EQ(queue.status().rejected, 1u);
}
TEST(FoundationLogging, DeferredMessageEncodesOnlyOnceAcrossReaders) {
    std::atomic<unsigned> calls{0}; auto message = std::make_shared<const lemo::PendingLog>([&] { ++calls; return "fixed message"; }, 20);
    std::vector<std::thread> readers; for (unsigned i = 0; i < 8; ++i) readers.emplace_back([&] { EXPECT_EQ(message->text(), "fixed message"); });
    for (auto &reader : readers) reader.join();
    EXPECT_EQ(calls, 1u);
    EXPECT_GE(message->bytes(), 20u);
}
class FoundationLogFiles : public lemo::test::FoundationFiles {};
TEST_F(FoundationLogFiles, AsyncFileDrainTailAndRetirementPreserveAcceptedWrites) {
    const auto file = root / "spool" / "log"; std::filesystem::create_directory(root / "spool");
    lemo::AsyncLogFile sink(file, 100);
    EXPECT_TRUE(sink.append_text("first"));
    EXPECT_TRUE(sink.append_text("second"));
    lemo::drain_logging();
    EXPECT_EQ(read(file), "first\nsecond\n");
    EXPECT_EQ(sink.tail(7), "second\n");
    const auto archive = root / "archive";
    EXPECT_TRUE(lemo::retire_log_files({sink}, root / "spool", archive)); lemo::drain_logging();
    EXPECT_FALSE(std::filesystem::exists(root / "spool"));
    EXPECT_TRUE(std::filesystem::exists(archive));
    EXPECT_EQ(read(archive / "log"), "first\nsecond\n");
}

TEST(FoundationEnvironment, CanonicalAndLegacyNormalizationConflictsAndPassthrough) {
    lemo::test::FoundationEnvironment environment;
    environment.set("LEMO_QUERY_TRACE_ENABLED", nullptr); environment.set("LEMO_QUERY_TRACE_ENABLED", "true");
    EXPECT_STREQ(lemo::get_environment("LEMO_QUERY_TRACE_ENABLED"), "1");
    environment.set("LEMO_QUERY_TRACE_ENABLED", "1");
    EXPECT_STREQ(lemo::get_environment("LEMO_QUERY_TRACE_ENABLED"), "1");
    environment.set("LEMO_QUERY_TRACE_ENABLED", "0");
    EXPECT_STREQ(lemo::get_environment("LEMO_QUERY_TRACE_ENABLED"), "0");
    environment.set("LEMO_QUERY_TRACE_ENABLED", nullptr); environment.set("LEMO_QUERY_TRACE_ENABLED", "maybe");
    EXPECT_THROW(lemo::get_environment("LEMO_QUERY_TRACE_ENABLED"), std::invalid_argument);
    environment.set("LEMO_QUERY_TRACE_ENABLED", "off");
    EXPECT_STREQ(lemo::get_environment("LEMO_QUERY_TRACE_ENABLED"), "0");
    environment.set("FOUNDATION_UT_VALUE", "raw");
    EXPECT_STREQ(lemo::get_environment("FOUNDATION_UT_VALUE"), "raw");
}
TEST(FoundationEnvironment, RetiredNamesAreCheckedInOrderOnEveryLookup) {
    lemo::test::FoundationEnvironment environment;
    environment.set("LEMO_QUERY_TRACE", nullptr);
    environment.set("LEMO_WORKER_THREADS", nullptr);
    environment.set("LEMO_WORKER_SLOTS", "3");
    EXPECT_STREQ(lemo::get_environment("LEMO_WORKER_SLOTS"), "3");
    const auto direct = lemo_environment_lookup("LEMO_QUERY_TRACE");
    EXPECT_STREQ(direct.error, "retired environment setting");
    EXPECT_STREQ(direct.retired_suffix, "QUERY_TRACE");
    EXPECT_STREQ(direct.replacement_suffix, "QUERY_TRACE_ENABLED");

    environment.set("LEMO_QUERY_TRACE", "");
    environment.set("LEMO_WORKER_THREADS", "2");
    const auto conflict = lemo_environment_lookup("LEMO_WORKER_SLOTS");
    EXPECT_STREQ(conflict.error, "retired environment setting");
    EXPECT_STREQ(conflict.retired_suffix, "WORKER_THREADS");
    EXPECT_STREQ(conflict.replacement_suffix, "WORKER_ENGINE_THREADS");
    environment.set("LEMO_WORKER_THREADS", nullptr);
    EXPECT_STREQ(lemo_environment_lookup("LEMO_WORKER_SLOTS").retired_suffix, "QUERY_TRACE");
    environment.set("LEMO_QUERY_TRACE", nullptr);
    EXPECT_STREQ(lemo::get_environment("LEMO_WORKER_SLOTS"), "3");
}
TEST(FoundationTrace, NestedRpcContextsRestoreThreadDecisionAndParent) {
    lemo::test::FoundationEnvironment environment; environment.set("LEMO_QUERY_TRACE_ENABLED", "0"); environment.set("LEMO_QUERY_TRACE_ENABLED", nullptr);
    const auto previous = lemo_query_trace_exchange(-1);
    struct Restore { int value; ~Restore() { lemo_query_trace_exchange(value); } } restore{previous};
    const std::string parent = "00-0123456789abcdef0123456789abcdef-0123456789abcdef-01";
    EXPECT_TRUE(lemo::valid_rpc_trace_parent(parent));
    EXPECT_FALSE(lemo_query_trace_enabled());
    { lemo::RpcTraceContext outer(parent);
    EXPECT_EQ(lemo::current_rpc_trace_parent(), parent);
      { lemo::RpcTraceContext inner("invalid");
    EXPECT_FALSE(lemo_query_trace_enabled());
    EXPECT_TRUE(lemo::current_rpc_trace_parent().empty()); }
      EXPECT_EQ(lemo::current_rpc_trace_parent(), parent);
      auto other = std::async(std::launch::async, [] { return lemo::current_rpc_trace_parent(); });
    EXPECT_TRUE(other.get().empty()); }
    EXPECT_FALSE(lemo_query_trace_enabled());
    EXPECT_FALSE(lemo::valid_rpc_trace_parent("00-00000000000000000000000000000000-0123456789abcdef-01"));
    EXPECT_FALSE(lemo::valid_rpc_trace_parent("00-0123456789abcdef0123456789abcdef-0000000000000000-01"));
}
TEST(FoundationDiagnostic, NestedFailureReportsOnceAndRestoresContext) {
    std::vector<std::string> records; lemo::LogContext context; context.query_id = "query";
    { lemo::CompilationDiagnosticScope scope(context, [&](lemo::LogRecord record) { records.push_back(record.str()); });
      EXPECT_THROW(lemo::diagnose_compilation("outer", "outer.cpp", 1, [] { return "outer node"; }, [&] {
          lemo::diagnose_compilation("inner", "inner.cpp", 2, [] { return "inner node"; }, [] { throw std::runtime_error("fixed failure"); });
      }), std::runtime_error);
      ASSERT_EQ(records.size(), 1u);
    EXPECT_NE(records[0].find("fixed failure"), std::string::npos);
      EXPECT_NE(records[0].find("outer{outer node} -> inner{inner node}"), std::string::npos);
      EXPECT_NE(records[0].find("\"query_id\":\"query\""), std::string::npos);
      EXPECT_THROW(lemo::diagnose_compilation("cancel", "test.cpp", 3, [] { return "cancel"; }, [] { throw lemo::Cancelled(); }), lemo::Cancelled);
      EXPECT_EQ(records.size(), 1u); }
    EXPECT_TRUE(lemo::CompilationDiagnosticScope::context().query_id.empty());
    EXPECT_EQ(lemo::compilation_diagnostic_detail::current, nullptr);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
