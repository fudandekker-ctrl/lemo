#pragma once
#include "cspark/common/query_trace.h"
#include <string>
#include <utility>
#include <vector>

namespace cspark {
// Observation only; owned values may cross asynchronous boundaries. Never part
// of canonical requests, scheduling identity, replay or recovery decisions.
std::string new_rpc_trace_parent(const std::string &parent = {});
bool valid_rpc_trace_parent(const std::string &value) noexcept;
std::string current_rpc_trace_parent() noexcept;
class RpcTraceContext {
public:
    explicit RpcTraceContext(std::string parent) noexcept;
    ~RpcTraceContext() noexcept;
    RpcTraceContext(const RpcTraceContext &) = delete;
    RpcTraceContext &operator=(const RpcTraceContext &) = delete;
private:
    std::string previous_;
    int previous_decision_;
};
struct RpcTaskTraceLink {
    std::string submission, query;
    unsigned stage, task, attempt;
    std::string state;
};
// A notification RPC may link several Attempts, including different traces.
class RpcTaskTraceLinks {
public:
    explicit RpcTaskTraceLinks(std::vector<RpcTaskTraceLink> links) noexcept;
    ~RpcTaskTraceLinks() noexcept;
    RpcTaskTraceLinks(const RpcTaskTraceLinks &) = delete;
    RpcTaskTraceLinks &operator=(const RpcTaskTraceLinks &) = delete;
private:
    std::vector<RpcTaskTraceLink> previous_;
};
void rpc_task_trace_link(const std::string &submission, const std::string &query,
    unsigned stage, unsigned task, unsigned attempt, const std::string &state) noexcept;
}
