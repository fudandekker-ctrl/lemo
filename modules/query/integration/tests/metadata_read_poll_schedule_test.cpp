#include "gtest_runner.hpp"
#include "../src/read/read_poll_schedule.hpp"

namespace {
using lemo::read_detail::ReadPollSchedule;
using namespace std::chrono_literals;
using TimePoint = ReadPollSchedule::TimePoint;

TEST(MetadataReadPollSchedule, ProgressWakesOneWaitingScope) {
    ReadPollSchedule first, second;
    const TimePoint now{1s};
    ASSERT_LE(first.due(), now);
    first.begin();
    second.begin();
    first.complete(now, false);
    second.complete(now, false);
    EXPECT_EQ(first.due(), now + 250ms);
    first.notify(now);
    EXPECT_LE(first.due(), now);
    EXPECT_EQ(second.due(), now + 250ms);
}

TEST(MetadataReadPollSchedule, WorkerProbeDoesNotPostponeAnEarlierCheckOrFinalProof) {
    ReadPollSchedule schedule;
    const TimePoint now{1s};
    schedule.begin();
    schedule.complete(now, false);
    schedule.notify(now, true);
    EXPECT_EQ(schedule.due(), now + 20ms);
    schedule.notify(now + 5ms, true);
    EXPECT_EQ(schedule.due(), now + 20ms);
    schedule.notify(now + 6ms);
    EXPECT_EQ(schedule.due(), now + 6ms);
}

TEST(MetadataReadPollSchedule, ConcurrentProofsCoalesceWithoutReentry) {
    ReadPollSchedule schedule;
    const TimePoint now{1s};
    schedule.begin();
    schedule.notify(now);
    schedule.notify(now);
    EXPECT_GT(schedule.due(), now + 1s);
    schedule.complete(now, false);
    ASSERT_LE(schedule.due(), now);
    schedule.begin();
    schedule.complete(now, false);
    EXPECT_EQ(schedule.due(), now + 250ms);
}

TEST(MetadataReadPollSchedule, FailurePreservesBackoffAcrossLateNotifications) {
    ReadPollSchedule schedule;
    const TimePoint now{1s};
    schedule.begin();
    schedule.notify(now);
    schedule.complete(now, true);
    EXPECT_EQ(schedule.due(), now + 250ms);
    schedule.notify(now);
    EXPECT_EQ(schedule.due(), now + 250ms);
    schedule.begin();
    schedule.notify(now + 250ms);
    schedule.complete(now + 250ms, false);
    EXPECT_LE(schedule.due(), now + 250ms);
}
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
