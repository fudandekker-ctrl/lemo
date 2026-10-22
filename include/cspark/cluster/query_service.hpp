#pragma once
#include "cspark/cluster/registry.hpp"

namespace cspark {
// The caller owns SQL semantics; this module only manages queries and execution.
using ClusterCompiler = std::function<ExecutionPlan(const std::string &, uint32_t)>;
class ClusterQueryService {
public:
    ClusterQueryService(Endpoint bind, std::string advertise_host, std::filesystem::path root,
                        ClusterCompiler compiler, NetworkOptions options = {}, int lease_ms = 5000);
    ~ClusterQueryService();
    Endpoint endpoint() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
} // namespace cspark
