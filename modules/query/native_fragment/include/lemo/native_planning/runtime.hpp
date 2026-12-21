#pragma once
#include <memory>

namespace duckdb { class DuckDB; }
namespace lemo {
// Service-owned engine with immutable instance configuration. Every request
// creates its own Connection; sessions retain this owner through fragment encoding.
class NativePlanningRuntime {
public:
    // A planning field may retain only a factory-owned native control block.
    // The ordinary constructor remains usable outside the managed graph.
    static std::shared_ptr<NativePlanningRuntime> create_native_safe();
    static bool is_native_safe(const std::shared_ptr<NativePlanningRuntime> &);
    NativePlanningRuntime();
    ~NativePlanningRuntime();
    NativePlanningRuntime(const NativePlanningRuntime &) = delete;
    NativePlanningRuntime &operator=(const NativePlanningRuntime &) = delete;
    duckdb::DuckDB &database() const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
}
