#pragma once
#include "lemo/execution/columnar/cached_batch_serializer.hpp"
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include <stdexcept>

namespace lemo { class NativeCacheReadMiss; }
namespace lemo::catalyst {
template<> struct NativeQualification<NativeCacheReadMiss> {
    static void validate(const NativeCacheReadMiss &) {}
};
}

namespace lemo {
class NativeCacheReadMiss final : public std::runtime_error,
        public catalyst::PlanningNativeError<NativeCacheReadMiss> {
public:
    NativeCacheReadMiss() : std::runtime_error("native cache generation changed during planning") {}
};
execution::columnar::CacheRuntime::Ptr make_native_disk_cache_runtime(execution::PlanningOwnerAccess &);
}
