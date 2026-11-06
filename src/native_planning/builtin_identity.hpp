#pragma once
#include "cspark/duckdb/builtin_identity.hpp"
#include "cspark/native_planning/runtime.hpp"
#include <mutex>
namespace cspark {
// Service owners capture before publication. Legacy standalone APIs have no
// such owner: bootstrap the same immutable snapshot once, then release the
// temporary owner before thread-local engine allocator teardown at process exit.
inline void ensure_native_builtin_identities() {
    if(!builtin_identities_ready()) {
        static std::mutex bootstrap_mutex;
        std::lock_guard<std::mutex> lock(bootstrap_mutex);
        if(!builtin_identities_ready()) {const NativePlanningRuntime standalone;}
    }
}
}
