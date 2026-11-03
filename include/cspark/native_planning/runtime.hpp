#pragma once
#include "cspark/plan/native_optimizer.hpp"
#include <memory>

namespace duckdb { class DuckDB; }
namespace cspark {
// Service-owned engine with immutable instance configuration. Every request
// creates its own Connection; sessions retain this owner through fragment encoding.
class NativePlanningRuntime {
public:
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
