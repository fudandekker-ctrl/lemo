/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/scheduler/executor_loss_reason.hpp"
#include "cspark/rdd/executor_exit_code.hpp"
#include <utility>

namespace cspark::scheduler {
ExecutorLossReason::ExecutorLossReason(std::string message) : message(std::move(message)) {}
std::string ExecutorLossReason::to_string() const { return message; }

ExecutorExited::ExecutorExited(int32_t exit_code, bool exit_caused_by_app, std::string reason)
    : ExecutorLossReason(reason), exit_code(exit_code), exit_caused_by_app(exit_caused_by_app),
      reason(std::move(reason)) {}
ExecutorExited::ExecutorExited(int32_t exit_code, bool exit_caused_by_app)
    : ExecutorExited(exit_code, exit_caused_by_app, executor::ExecutorExitCode::explain_exit_code(exit_code)) {}

ExecutorKilled::ExecutorKilled() : ExecutorLossReason("Executor killed by driver.") {}
const std::shared_ptr<ExecutorKilled> &ExecutorKilled::instance() {
    static const auto value = std::shared_ptr<ExecutorKilled>(new ExecutorKilled);
    return value;
}
LossReasonPending::LossReasonPending() : ExecutorLossReason("Pending loss reason.") {}
const std::shared_ptr<LossReasonPending> &LossReasonPending::instance() {
    static const auto value = std::shared_ptr<LossReasonPending>(new LossReasonPending);
    return value;
}

ExecutorProcessLost::ExecutorProcessLost(std::string message,
    std::optional<std::string> worker_host, bool caused_by_app)
    : ExecutorLossReason(message), _message(std::move(message)), worker_host(std::move(worker_host)),
      caused_by_app(caused_by_app) {}
ExecutorDecommission::ExecutorDecommission(std::optional<std::string> worker_host, std::string reason)
    : ExecutorLossReason(msg_prefix + reason), worker_host(std::move(worker_host)), reason(std::move(reason)) {}
}
