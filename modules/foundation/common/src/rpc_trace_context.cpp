#include "lemo/common/rpc_trace.hpp"

namespace lemo {
namespace {
thread_local std::string active_parent;
}
bool valid_rpc_trace_parent(const std::string &value) noexcept {
    if (value.size() != 55 || value.compare(0,3,"00-") || value[35]!='-' || value[52]!='-' ||
        value.compare(53,2,"01")) return false;
    for (size_t i=3;i<52;++i) if (i!=35 && !((value[i]>='0' && value[i]<='9') || (value[i]>='a' && value[i]<='f'))) return false;
    return value.find_first_not_of('0',3)<35 && value.find_first_not_of('0',36)<52;
}
std::string current_rpc_trace_parent() noexcept {
    if(!lemo_query_trace_enabled())return {};
    try{return active_parent;}catch(...){return {};}
}
RpcTraceContext::RpcTraceContext(std::string parent) noexcept
    : previous_(std::move(active_parent)), previous_decision_(lemo_query_trace_exchange(valid_rpc_trace_parent(parent) ? 1 : 0)) {
    active_parent = valid_rpc_trace_parent(parent) ? std::move(parent) : std::string{};
}
RpcTraceContext::~RpcTraceContext() noexcept { active_parent=std::move(previous_); lemo_query_trace_exchange(previous_decision_); }
} // namespace lemo
