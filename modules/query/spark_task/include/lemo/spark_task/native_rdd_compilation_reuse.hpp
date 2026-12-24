#pragma once
#include "lemo/execution/planning_heap.hpp"
#include "lemo/common/schema.hpp"
#include <memory>
#include <optional>

namespace lemo {
class NativeBatchPlanningRDD;
class NativeRDDOutputLayout;
struct NativeRDDRegionSelection;
struct NativeRDDCompiledRegion;
// Lexical owner-thread scope for qualified compiled computations only.
// Layout preparation is explicit; this scope never prepares or caches layouts.
// A retained compiled result keeps its authenticated output layout alive.
class NativeRDDCompilationReuseScope final {
public:
    NativeRDDCompilationReuseScope();
    ~NativeRDDCompilationReuseScope();
    NativeRDDCompilationReuseScope(const NativeRDDCompilationReuseScope &) = delete;
    NativeRDDCompilationReuseScope &operator=(const NativeRDDCompilationReuseScope &) = delete;
    // Only the actual export root will need a separate direct-compute layout.
    void request_direct_output(const NativeBatchPlanningRDD &);
    static bool wants_direct_output(const NativeBatchPlanningRDD &);
    // Fixed-source compilation only; identity and complete selected inputs must
    // match. Values are retained only in this lexical compilation scope.
    static bool find_compilation(const NativeRDDRegionSelection &, const StorageSchema &, NativeRDDCompiledRegion &);
    static void publish_compilation(const NativeRDDRegionSelection &, const StorageSchema &, const NativeRDDCompiledRegion &);
private:
    struct Impl;
    std::unique_ptr<Impl> impl_;
    NativeRDDCompilationReuseScope *previous_;
    static thread_local NativeRDDCompilationReuseScope *active_;
};
} // namespace lemo
