#include "gtest_runner.hpp"
#include "../src/download_timeout.hpp"
namespace {
TEST(FoundationDownloadTimeout, LocalConsumptionDoesNotExpireAndResumeRearms) {
    grpc::ClientContext context;
    lemo::transport_detail::DownloadTimeout timeout(context, 60000);
    auto &alarm = *grpc::Alarm::current;
    timeout.received(); alarm.fire(true);
    EXPECT_FALSE(timeout.expired()); EXPECT_EQ(context.cancellations, 0u);
    timeout.resume(); EXPECT_EQ(alarm.sets, 2u);
    alarm.fire(true); EXPECT_EQ(alarm.sets, 3u);
    EXPECT_FALSE(timeout.expired()); EXPECT_EQ(context.cancellations, 0u);
}
TEST(FoundationDownloadTimeout, ExpiredWaitCancelsOnceAndCannotBeResumed) {
    grpc::ClientContext context;
    // An already elapsed deadline deterministically takes the expiry branch.
    lemo::transport_detail::DownloadTimeout timeout(context, -1);
    auto &alarm = *grpc::Alarm::current;
    alarm.fire(true);
    EXPECT_TRUE(timeout.expired()); EXPECT_EQ(context.cancellations, 1u);
    timeout.resume(); EXPECT_EQ(alarm.sets, 1u);
    timeout.rethrow_error();
}
TEST(FoundationDownloadTimeout, RearmFailureCancelsAndPreservesOriginalException) {
    grpc::ClientContext context;
    lemo::transport_detail::DownloadTimeout timeout(context, 60000);
    grpc::Alarm::fail_next = true; grpc::Alarm::current->fire(true);
    EXPECT_EQ(context.cancellations, 1u);
    EXPECT_FALSE(timeout.expired());
    EXPECT_THROW(timeout.rethrow_error(), std::runtime_error);
    EXPECT_THROW(timeout.received(), std::runtime_error);
    EXPECT_THROW(timeout.resume(), std::runtime_error);
}
TEST(FoundationDownloadTimeout, InitialFailureUnwindsAndNextTimerRemainsUsable) {
    grpc::ClientContext context; grpc::Alarm::fail_next = true;
    EXPECT_THROW((lemo::transport_detail::DownloadTimeout(context, 60000)), std::runtime_error);
    EXPECT_EQ(grpc::Alarm::current, nullptr);
    { lemo::transport_detail::DownloadTimeout timeout(context, 60000); }
    EXPECT_EQ(grpc::Alarm::current, nullptr); EXPECT_EQ(context.cancellations, 0u);
}
}
int main(int argc, char **argv) { lemo::test::initialize_googletest(argc, argv); return RUN_ALL_TESTS(); }
