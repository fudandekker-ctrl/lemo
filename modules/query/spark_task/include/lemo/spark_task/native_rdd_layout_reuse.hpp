#pragma once
#include "lemo/execution/planning_heap.hpp"
#include "lemo/common/schema.hpp"
#include <memory>
#include <optional>

namespace lemo {
class NativeBatchPlanningRDD;
class NativeRDDOutputLayout;
// Lexical owner-thread scope only. Each scope starts empty (including nested
// scopes); completed layouts are retained through controlled external Roots.
// No provider, graph address or Borrow escapes its current checked callback.
class NativeRDDLayoutReuseScope final {
public:
    NativeRDDLayoutReuseScope();
    ~NativeRDDLayoutReuseScope();
    NativeRDDLayoutReuseScope(const NativeRDDLayoutReuseScope &) = delete;
    NativeRDDLayoutReuseScope &operator=(const NativeRDDLayoutReuseScope &) = delete;
private:
    friend execution::PlanningBorrow<const NativeRDDOutputLayout> native_rdd_output_layout(
        execution::PlanningBorrow<const NativeBatchPlanningRDD>, const std::optional<Schema> &);
    using Owner = execution::PlanningBorrow<const NativeBatchPlanningRDD>;
    using Layout = execution::PlanningBorrow<const NativeRDDOutputLayout>;
    Layout find(const Owner &) const;
    void publish(const Owner &, const Layout &);
    struct Impl;
    std::unique_ptr<Impl> impl_;
    NativeRDDLayoutReuseScope *previous_;
    static thread_local NativeRDDLayoutReuseScope *active_;
};
} // namespace lemo
