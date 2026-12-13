#include "gtest_runner.hpp"
// Oracle: Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// ExecutorLossReason.scala, ExecutorExitCode.scala and SparkExitCode.scala definitions.
// Dedicated suite names were searched in the pinned recursive source tree listing;
// these native assertions derive from the source definitions, not a migrated Scala suite.
#include "lemo/scheduler/executor_loss_reason.hpp"
#include "lemo/scheduler/dag_scheduler_event.hpp"
#include "lemo/rdd/executor_exit_code.hpp"
#include "lemo/rdd/spark_exit_code.hpp"
#include <iostream>
#include <limits>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <vector>

namespace {
namespace s = lemo::scheduler;
using E = lemo::executor::ExecutorExitCode;
using S = lemo::util::SparkExitCode;
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
static_assert(!std::is_default_constructible_v<s::ExecutorLossReason>);
static_assert(!std::is_copy_constructible_v<s::ExecutorKilled>);
static_assert(!std::is_move_constructible_v<s::ExecutorKilled>);
static_assert(!std::is_default_constructible_v<s::ExecutorKilled>);
static_assert(!std::is_copy_constructible_v<s::LossReasonPending>);
static_assert(!std::is_move_constructible_v<s::LossReasonPending>);
static_assert(!std::is_default_constructible_v<s::LossReasonPending>);
#define CONST_FIELD(type, field) static_assert(std::is_const_v<decltype(s::type::field)>);
CONST_FIELD(ExecutorLossReason, message)
CONST_FIELD(ExecutorExited, exit_code)
CONST_FIELD(ExecutorExited, exit_caused_by_app)
CONST_FIELD(ExecutorExited, reason)
CONST_FIELD(ExecutorLossMessage, decommission_finished)
CONST_FIELD(ExecutorProcessLost, _message)
CONST_FIELD(ExecutorProcessLost, worker_host)
CONST_FIELD(ExecutorProcessLost, caused_by_app)
CONST_FIELD(ExecutorDecommission, worker_host)
CONST_FIELD(ExecutorDecommission, reason)
CONST_FIELD(ExecutorDecommission, msg_prefix)
#undef CONST_FIELD
class CustomReason : public s::ExecutorLossReason {
public:
    CustomReason() : ExecutorLossReason("base message") {}
    std::string to_string() const override { return "custom display"; }
};
class DerivedExit : public s::ExecutorExited { public: using ExecutorExited::ExecutorExited; };
class DerivedProcessLost : public s::ExecutorProcessLost { public: using ExecutorProcessLost::ExecutorProcessLost; };
class DerivedDecommission : public s::ExecutorDecommission { public: using ExecutorDecommission::ExecutorDecommission; };

void exit_codes() {
    static_assert(S::exit_success == 0 && S::exit_failure == 1 && S::error_misuse_shell_builtin == 2);
    static_assert(S::error_path_not_found == 3 && S::exceed_max_executor_failures == 11);
    static_assert(S::uncaught_exception == 50 && S::uncaught_exception_twice == 51 && S::oom == 52);
    static_assert(S::driver_timeout == 124 && S::error_command_not_found == 127);
    static_assert(E::disk_store_failed_to_create_dir == 53);
    static_assert(E::external_block_store_failed_to_initialize == 54);
    static_assert(E::external_block_store_failed_to_create_dir == 55);
    static_assert(E::heartbeat_failure == 56 && E::killed_by_task_reaper == 57);
    static_assert(E::block_manager_reregistration_failed == 58);
    const std::vector<std::pair<int32_t, std::string>> cases = {
        {50, "Uncaught exception"},
        {51, "Uncaught exception, and logging the exception failed"},
        {52, "OutOfMemoryError"},
        {53, "Failed to create local directory (bad spark.local.dir?)"},
        {54, "ExternalBlockStore failed to initialize."},
        {55, "ExternalBlockStore failed to create a local temporary directory."},
        {56, "Unable to send heartbeats to driver."},
        {57, "Executor killed by TaskReaper."},
        {58, "Executor killed due to a failure of block manager re-registration."},
        {0, "Unknown executor exit code (0)"},
        {1, "Unknown executor exit code (1)"},
        {2, "Unknown executor exit code (2)"},
        {3, "Unknown executor exit code (3)"},
        {11, "Unknown executor exit code (11)"},
        {124, "Unknown executor exit code (124)"},
        {127, "Unknown executor exit code (127)"},
        {128, "Unknown executor exit code (128)"},
        {129, "Unknown executor exit code (129) (died from signal 1?)"},
        {-1, "Unknown executor exit code (-1)"},
        {std::numeric_limits<int32_t>::max(),
            "Unknown executor exit code (2147483647) (died from signal 2147483519?)"},
        {std::numeric_limits<int32_t>::min(), "Unknown executor exit code (-2147483648)"}
    };
    for (const auto &entry : cases) {
        check(E::explain_exit_code(entry.first) == entry.second, "source exit-code explanation");
        s::ExecutorExited inferred(entry.first, false);
        check(inferred.exit_code == entry.first && !inferred.exit_caused_by_app &&
            inferred.reason == entry.second && inferred.message == entry.second &&
            inferred.to_string() == entry.second, "two-argument ExecutorExited delegates explanation");
    }
}

void loss_reasons() {
    s::ExecutorLossReason base("original");
    check(base.message == "original" && base.to_string() == "original", "base display is message");
    s::ExecutorLossReason empty("");
    check(empty.to_string().empty(), "base empty string is preserved");
    CustomReason custom;
    const s::ExecutorLossReason &custom_base = custom;
    check(custom_base.message == "base message" && custom_base.to_string() == "custom display",
        "base is extensible and display virtual");
    DerivedExit explicit_exit(53, true, "caller reason");
    check(explicit_exit.exit_code == 53 && explicit_exit.exit_caused_by_app &&
        explicit_exit.reason == "caller reason" && explicit_exit.message == "caller reason" &&
        explicit_exit.to_string() == "caller reason", "explicit exit reason overrides explanation");
    s::ExecutorExited empty_exit(52, false, "");
    check(empty_exit.reason.empty() && empty_exit.message.empty(), "explicit empty exit reason preserved");
    check(s::ExecutorLossMessage::decommission_finished == "Finished decommissioning", "completion message");
    auto killed = s::ExecutorKilled::instance();
    auto pending = s::LossReasonPending::instance();
    check(killed == s::ExecutorKilled::instance() && pending == s::LossReasonPending::instance(),
        "singleton identities are stable");
    check(killed->message == "Executor killed by driver." && killed->to_string() == killed->message,
        "killed message");
    check(pending->message == "Pending loss reason." && pending->to_string() == pending->message,
        "pending message");
    check(static_cast<const s::ExecutorLossReason *>(killed.get()) != pending.get(),
        "two source singleton objects remain distinct");

    DerivedProcessLost process;
    check(process._message == "Executor Process Lost" && process.message == process._message &&
        process.to_string() == process._message && !process.worker_host && process.caused_by_app,
        "process lost source defaults");
    s::ExecutorProcessLost host_lost("lost host", "host", false);
    check(host_lost._message == "lost host" && host_lost.message == "lost host" &&
        host_lost.worker_host == std::optional<std::string>("host") && !host_lost.caused_by_app,
        "process source fields");
    s::ExecutorProcessLost empty_process("", "", true);
    check(empty_process._message.empty() && empty_process.message.empty() &&
        empty_process.worker_host.has_value() && empty_process.worker_host->empty(),
        "process Some(empty) differs from None");

    DerivedDecommission decommission;
    check(!decommission.worker_host && decommission.reason.empty() &&
        decommission.message == "Executor decommission: " &&
        decommission.to_string() == "Executor decommission: " &&
        s::ExecutorDecommission::msg_prefix == "Executor decommission: ", "decommission defaults/prefix");
    s::ExecutorDecommission detail("worker", "drained");
    check(detail.worker_host == std::optional<std::string>("worker") && detail.reason == "drained" &&
        detail.message == "Executor decommission: drained", "decommission fields and prefixed base");
    s::ExecutorDecommission empty_host("", "");
    check(empty_host.worker_host.has_value() && empty_host.worker_host->empty() && empty_host.reason.empty(),
        "decommission Some(empty) differs from None");
    s::ExecutorDecommission none_detail(std::nullopt, "no host");
    check(!none_detail.worker_host && none_detail.reason == "no host" &&
        none_detail.message == "Executor decommission: no host", "reason independent of optional host");
}

void event_consumer() {
    auto reason = std::make_shared<s::ExecutorExited>(56, true);
    std::weak_ptr<s::ExecutorLossReason> weak = reason;
    s::ExecutorLost event("executor-7", reason);
    check(event.exec_id == "executor-7" && event.reason.get() == reason.get(),
        "real ExecutorLost metadata consumer retains original reason object");
    reason.reset();
    check(!weak.expired() && event.reason == weak.lock() &&
        event.reason->to_string() == "Unable to send heartbeats to driver.",
        "event owns reason after producer release");
    s::ExecutorLost singleton_event("executor-8", s::LossReasonPending::instance());
    check(singleton_event.reason.get() == s::LossReasonPending::instance().get(),
        "real event accepts pending singleton without cloning");
}
}

TEST(ExecutorLossReason, ExitCodes) {
    exit_codes();
}

TEST(ExecutorLossReason, LossReasons) {
    loss_reasons();
}

TEST(ExecutorLossReason, EventConsumer) {
    event_consumer();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
