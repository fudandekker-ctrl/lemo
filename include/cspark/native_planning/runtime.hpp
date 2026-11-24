#pragma once
#include "cspark/plan/native_optimizer.hpp"
#include <memory>

namespace duckdb { class DuckDB; }
namespace cspark {
// Service-owned engine with immutable instance configuration. Every request
// creates its own Connection; sessions retain this owner through fragment encoding.
class NativePlanningRuntime {
public:
    // A planning field may retain only a factory-owned native control block.
    // The ordinary constructor remains usable outside the managed graph.
    static std::shared_ptr<NativePlanningRuntime> create_native_safe(const NativeOptimizerOptions & = {});
    static bool is_native_safe(const std::shared_ptr<NativePlanningRuntime> &);
    explicit NativePlanningRuntime(const NativeOptimizerOptions & = {});
    ~NativePlanningRuntime();
    NativePlanningRuntime(const NativePlanningRuntime &) = delete;
    NativePlanningRuntime &operator=(const NativePlanningRuntime &) = delete;
    duckdb::DuckDB &database() const;
    void require_options(const NativeOptimizerOptions &) const;
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
};
NativeOptimizerOptions physical_kernel_options(NativeOptimizerOptions);
}
