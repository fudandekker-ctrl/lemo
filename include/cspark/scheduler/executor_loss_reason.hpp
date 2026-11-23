/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once

#include <cstdint>
#include <memory>
#include <optional>
#include <string>

namespace cspark::scheduler {
// Native owned strings cover the non-null String domain; no Scala Product/serde bridge.
class ExecutorLossReason {
public:
    explicit ExecutorLossReason(std::string message);
    virtual ~ExecutorLossReason() = default;
    virtual std::string to_string() const;
    const std::string message;
};

class ExecutorExited : public ExecutorLossReason {
public:
    ExecutorExited(int32_t exit_code, bool exit_caused_by_app, std::string reason);
    ExecutorExited(int32_t exit_code, bool exit_caused_by_app);
    const int32_t exit_code;
    const bool exit_caused_by_app;
    const std::string reason;
};

struct ExecutorLossMessage {
    inline static const std::string decommission_finished = "Finished decommissioning";
};

class ExecutorKilled final : public ExecutorLossReason {
public:
    static const std::shared_ptr<ExecutorKilled> &instance();
    ExecutorKilled(const ExecutorKilled &) = delete;
    ExecutorKilled(ExecutorKilled &&) = delete;
private:
    ExecutorKilled();
};

class LossReasonPending final : public ExecutorLossReason {
public:
    static const std::shared_ptr<LossReasonPending> &instance();
    LossReasonPending(const LossReasonPending &) = delete;
    LossReasonPending(LossReasonPending &&) = delete;
private:
    LossReasonPending();
};

class ExecutorProcessLost : public ExecutorLossReason {
public:
    explicit ExecutorProcessLost(std::string message = "Executor Process Lost",
        std::optional<std::string> worker_host = std::nullopt, bool caused_by_app = true);
    const std::string _message;
    const std::optional<std::string> worker_host;
    const bool caused_by_app;
};

class ExecutorDecommission : public ExecutorLossReason {
public:
    explicit ExecutorDecommission(std::optional<std::string> worker_host = std::nullopt,
        std::string reason = "");
    inline static const std::string msg_prefix = "Executor decommission: ";
    const std::optional<std::string> worker_host;
    const std::string reason;
};
}
