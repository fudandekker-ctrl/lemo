#include "gtest_runner.hpp"
// Oracle: Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// scheduler/TaskInfo.scala, scheduler/TaskLocality.scala and TaskState.scala.
// These assertions derive from those definitions, not a migrated Scala suite.
#include "lemo/scheduler/task_info.hpp"
#include "lemo/scheduler/dag_scheduler_event.hpp"
#include "lemo/rdd/accumulable_info.hpp"
#include <iostream>
#include <limits>
#include <stdexcept>
#include <string>
#include <type_traits>

namespace {
namespace s = lemo::scheduler;
using State = lemo::TaskState;
using Locality = s::TaskLocality;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class Error, class F> void rejects(F action, const std::string &message) {
    try {
        action();
    } catch (const Error &error) {
        check(std::string(error.what()).find(message) != std::string::npos,
            "rejection must preserve its declared reason");
        return;
    }
    throw std::runtime_error("expected metadata operation to reject");
}
s::TaskInfo info(int64_t launch = 100) {
    return s::TaskInfo(91, 7, 2, 19, launch, "executor-4", "host", Locality::RACK_LOCAL, true);
}
static_assert(std::has_virtual_destructor_v<s::TaskInfo>);
#define CONST_FIELD(field) static_assert(std::is_const_v<decltype(s::TaskInfo::field)>);
CONST_FIELD(task_id)
CONST_FIELD(index)
CONST_FIELD(attempt_number)
CONST_FIELD(partition_id)
CONST_FIELD(launch_time)
CONST_FIELD(executor_id)
CONST_FIELD(host)
CONST_FIELD(task_locality)
CONST_FIELD(speculative)
#undef CONST_FIELD

void enumerations() {
    const char *state_names[] = {"LAUNCHING", "RUNNING", "FINISHED", "FAILED", "KILLED", "LOST"};
    const bool failed[] = {false, false, false, true, false, true};
    const bool finished[] = {false, false, true, true, true, true};
    static_assert(State::LAUNCHING == 0 && State::RUNNING == 1 && State::FINISHED == 2 &&
        State::FAILED == 3 && State::KILLED == 4 && State::LOST == 5);
    for (int32_t i = 0; i != 6; ++i) {
        const auto state = static_cast<State::Value>(i);
        check(State::to_string(state) == state_names[i] && State::with_name(state_names[i]) == state,
            "source TaskState declaration order and exact names");
        check(State::is_failed(state) == failed[i] && State::is_finished(state) == finished[i],
            "TaskState failed and finished sets are distinct");
    }
    rejects<std::out_of_range>([] { State::with_name("running"); }, "running");
    rejects<std::out_of_range>([] { State::to_string(static_cast<State::Value>(6)); }, "TaskState");
    const char *locality_names[] = {"PROCESS_LOCAL", "NODE_LOCAL", "NO_PREF", "RACK_LOCAL", "ANY"};
    static_assert(Locality::PROCESS_LOCAL == 0 && Locality::NODE_LOCAL == 1 &&
        Locality::NO_PREF == 2 && Locality::RACK_LOCAL == 3 && Locality::ANY == 4);
    // Rows are constraints, columns are candidate conditions, in source order.
    const bool allowed[5][5] = {
        {true, false, false, false, false},
        {true, true, false, false, false},
        {true, true, true, false, false},
        {true, true, true, true, false},
        {true, true, true, true, true}
    };
    for (int32_t constraint = 0; constraint != 5; ++constraint) {
        const auto value = static_cast<Locality::Value>(constraint);
        check(Locality::to_string(value) == locality_names[constraint] &&
            Locality::with_name(locality_names[constraint]) == value,
            "source TaskLocality declaration order and exact names");
        for (int32_t condition = 0; condition != 5; ++condition)
            check(Locality::is_allowed(value, static_cast<Locality::Value>(condition)) ==
                allowed[constraint][condition], "complete source locality constraint matrix");
    }
    rejects<std::out_of_range>([] { Locality::with_name("ANY "); }, "ANY ");
    rejects<std::out_of_range>([] { Locality::to_string(static_cast<Locality::Value>(-1)); }, "TaskLocality");
}

void construction_and_states() {
    auto task = info();
    check(task.task_id == 91 && task.index == 7 && task.attempt_number == 2 && task.partition_id == 19 &&
        task.launch_time == 100 && task.executor_id == "executor-4" && task.host == "host" &&
        task.task_locality == Locality::RACK_LOCAL && task.speculative && task.id() == "7.2",
        "all constructor fields retained and id uses index rather than task or partition id");
    check(task.getting_result_time == 0 && task.finish_time == 0 && !task.failed && !task.killed &&
        task.launching && task.running() && !task.finished() && !task.successful() &&
        !task.getting_result() && task.status() == "RUNNING" && task.accumulables() &&
        task.accumulables()->empty(), "source initial status is RUNNING even while launching");
    s::TaskInfo historical(88, 3, 4, 80, "executor", "host", Locality::NO_PREF, false);
    check(historical.partition_id == -1 && historical.task_id == 88 && historical.index == 3 &&
        historical.attempt_number == 4 && historical.launch_time == 80 && !historical.speculative,
        "historical overload only supplies missing partition id");
    task.mark_getting_result(-1);
    task.failed = true;
    task.killed = true;
    check(task.getting_result() && task.status() == "GET RESULT",
        "any nonzero result time and running precedence follow source predicates");
    task.mark_getting_result(0);
    check(task.status() == "RUNNING", "running precedes stale failed and killed flags");
    task.launch_succeeded();
    check(!task.launching && task.status() == "RUNNING" && task.finish_time == 0 && task.failed && task.killed,
        "launchSucceeded changes only launching");
    task.finish_time = -2;
    check(task.finished() && !task.running() && task.status() == "FAILED",
        "nonzero public finishTime is finished and failed precedes killed");
    task.failed = false;
    check(task.status() == "KILLED", "killed status when failed is false");
    task.killed = false;
    check(task.successful() && task.status() == "SUCCESS", "source permits negative public finishTime");
    for (int32_t i = 0; i != 6; ++i) {
        const auto state = static_cast<State::Value>(i);
        task.failed = true;
        task.killed = true;
        task.mark_finished(state, 200 + i);
        check(task.finish_time == 200 + i && task.failed == (state == State::FAILED) &&
            task.killed == (state == State::KILLED), "markFinished sets both flags from exact enum equality");
        const std::string expected = state == State::FAILED ? "FAILED" :
            state == State::KILLED ? "KILLED" : "SUCCESS";
        check(task.status() == expected && task.successful() == (expected == "SUCCESS"),
            "markFinished accepts all source states including LOST without inferred failed mapping");
    }
    task.mark_finished(State::FAILED, 300);
    for (int64_t invalid : {int64_t(0), int64_t(-1), std::numeric_limits<int64_t>::min()}) {
        rejects<std::logic_error>([&] { task.mark_finished(State::KILLED, invalid); }, "positive");
        check(task.finish_time == 300 && task.failed && !task.killed,
            "invalid markFinished time must reject before mutating old terminal state");
    }
}

void durations() {
    auto task = info();
    try {
        task.duration();
        throw std::runtime_error("unfinished duration must throw");
    } catch (const s::TaskInfoDurationError &error) {
        check(std::string(error.error_class()) == "_LEGACY_ERROR_TEMP_3026" &&
            std::string(error.what()) == "duration() called on unfinished task",
            "native duration error preserves fixed source error condition and message");
    }
    task.mark_finished(State::FINISHED, 80);
    check(task.duration() == -20 && task.time_running(130) == 30 && task.time_running(90) == -10,
        "source duration can be negative and timeRunning remains current minus launch after finish");
    auto minimum_launch = info(std::numeric_limits<int64_t>::min());
    minimum_launch.mark_finished(State::FINISHED, std::numeric_limits<int64_t>::max());
    check(minimum_launch.duration() == -1 && minimum_launch.time_running(0) ==
        std::numeric_limits<int64_t>::min(), "Long subtraction wraps at minimum launch");
    auto maximum_launch = info(std::numeric_limits<int64_t>::max());
    maximum_launch.finish_time = std::numeric_limits<int64_t>::min();
    check(maximum_launch.duration() == 1 && maximum_launch.time_running(-2) ==
        std::numeric_limits<int64_t>::max(), "Long subtraction wraps at maximum launch");
}

class UnknownStatus : public s::TaskInfo {
public:
    using TaskInfo::TaskInfo;
    bool successful() const override { return false; }
};
class Subtype : public s::TaskInfo {
public:
    using TaskInfo::TaskInfo;
    int extra = 41;
    Ptr clone() const override { return std::make_shared<Subtype>(*this); }
};
class NullClone : public s::TaskInfo {
public:
    using TaskInfo::TaskInfo;
    Ptr clone() const override { return {}; }
};
void clones() {
    auto task = info();
    auto first = std::make_shared<s::AccumulableInfo>(s::AccumulableInfo{
        5, std::string("same"), {}, {}, false, false, {}});
    auto second = std::make_shared<s::AccumulableInfo>(s::AccumulableInfo{
        6, std::string("same"), {}, {}, false, false, {}});
    auto sequence = std::make_shared<const s::TaskInfo::Accumulables>(
        s::TaskInfo::Accumulables{first, first, second});
    task.set_accumulables(sequence);
    task.mark_getting_result(150);
    task.mark_finished(State::KILLED, 190);
    task.launch_succeeded();
    auto clone = task.clone();
    check(clone.get() != &task && clone->task_id == task.task_id && clone->index == task.index &&
        clone->attempt_number == task.attempt_number && clone->partition_id == task.partition_id &&
        clone->launch_time == task.launch_time && clone->executor_id == task.executor_id &&
        clone->host == task.host && clone->task_locality == task.task_locality &&
        clone->speculative == task.speculative && clone->getting_result_time == 150 &&
        clone->finish_time == 190 && !clone->failed && clone->killed && !clone->launching,
        "shallow clone preserves every immutable and mutable TaskInfo field");
    check(clone->accumulables() == sequence && clone->accumulables()->size() == 3 &&
        (*clone->accumulables())[0] == first && (*clone->accumulables())[1] == first &&
        (*clone->accumulables())[2] == second, "clone retains sequence identity, repeats and element identities");
    first->metadata = "visible";
    check((*clone->accumulables())[0]->metadata == std::optional<std::string>("visible"),
        "existing AccumulableInfo object remains shallow shared observation");
    clone->mark_finished(State::FAILED, 220);
    check(task.finish_time == 190 && task.killed && !task.failed,
        "clone scalar mutation does not change original TaskInfo");
    auto empty = task.clone_with_empty_accumulables();
    check(empty->accumulables() && empty->accumulables()->empty() &&
        task.accumulables() == sequence && empty->finish_time == 190 && empty->killed,
        "empty-accumulable clone changes only cloned sequence");
    task.set_accumulables({});
    check(!task.clone()->accumulables() && task.clone_with_empty_accumulables()->accumulables()->empty() &&
        !task.accumulables(), "null source sequence stays null except on explicit empty clone");
    UnknownStatus unknown(1, 0, 0, 0, "e", "h", Locality::ANY, false);
    unknown.mark_finished(State::FINISHED, 1);
    check(unknown.status() == "UNKNOWN", "source status respects overridden successful predicate");
    rejects<std::logic_error>([&] { unknown.clone(); }, "subtype clone requires an override");
    rejects<std::logic_error>([&] { unknown.clone_with_empty_accumulables(); }, "subtype clone requires an override");
    Subtype subtype(1, 0, 0, 0, "e", "h", Locality::ANY, false);
    subtype.extra = 99;
    subtype.set_accumulables(sequence);
    auto subtype_clone = std::dynamic_pointer_cast<Subtype>(subtype.clone_with_empty_accumulables());
    check(subtype_clone && subtype_clone->extra == 99 && subtype_clone->accumulables()->empty() &&
        subtype.accumulables() == sequence, "native explicit subtype clone preserves dynamic type without slicing");
    NullClone null_clone(1, 0, 0, 0, "e", "h", Locality::ANY, false);
    rejects<std::logic_error>([&] { null_clone.clone_with_empty_accumulables(); }, "clone returned null");
}

void real_event_payloads() {
    auto task = std::make_shared<s::TaskInfo>(91, 7, 2, 19, 100, "executor", "host", Locality::NODE_LOCAL, false);
    std::weak_ptr<s::TaskInfo> weak = task;
    s::BeginEvent begin({}, task);
    s::GettingResultEvent getting(task);
    s::CompletionEvent completion({}, {}, {}, {}, {}, task);
    check(begin.task_info == task && getting.task_info == task && completion.task_info == task,
        "three real DAGScheduler event classes retain same nonnull TaskInfo");
    task->mark_getting_result(110);
    check(begin.task_info->status() == "GET RESULT" && getting.task_info->getting_result_time == 110,
        "event holders observe shared TaskInfo mutation");
    task.reset();
    check(!weak.expired(), "event owns TaskInfo after producer releases its reference");
    completion.task_info->mark_finished(State::FINISHED, 160);
    check(begin.task_info->status() == "SUCCESS" && getting.task_info->duration() == 60 &&
        completion.task_info == weak.lock(), "source event ownership and shared terminal observation");
    // Task identity is covered by task_core; TaskEndReason is still absent.
    // Null fields above test no Task execution or scheduler handler.
}
}

TEST(TaskInfo, Enumerations) {
    enumerations();
}

TEST(TaskInfo, ConstructionAndStates) {
    construction_and_states();
}

TEST(TaskInfo, Durations) {
    durations();
}

TEST(TaskInfo, Clones) {
    clones();
}

TEST(TaskInfo, RealEventPayloads) {
    real_event_payloads();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
