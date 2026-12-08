#include "lemo/cli/native_materialization_failure.hpp"
#include "lemo/common/cancelled.hpp"
#include "lemo/worker/client.hpp"
#include "lemo/transport/grpc.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/plan/physical_types.hpp"
#include <filesystem>
#include <any>
#include <optional>
#include <future>
#include <ios>
#include <typeinfo>

namespace lemo::catalyst {
// All these exact project errors own only runtime_error text, plus the fields
// listed below. None adopts a user-controlled shared block or a callback.
#define LEMO_MATERIALIZATION_NATIVE_TEXT(Type) \
template<> struct ExternalPlanningNativeErrorQualification<Type> { \
    static bool allows(const Type &) { return true; } \
};
LEMO_MATERIALIZATION_NATIVE_TEXT(WorkerCapabilityError)
LEMO_MATERIALIZATION_NATIVE_TEXT(NetworkError)
LEMO_MATERIALIZATION_NATIVE_TEXT(RetryableNetworkError)
LEMO_MATERIALIZATION_NATIVE_TEXT(WorkerBusy)
// phase enum and optional C API enum, with no engine object or owned pointer.
LEMO_MATERIALIZATION_NATIVE_TEXT(DuckDBQueryError)
// The one extra field is its owned sqlstate string.
LEMO_MATERIALIZATION_NATIVE_TEXT(ClusterQueryError)
LEMO_MATERIALIZATION_NATIVE_TEXT(CachePartitionUnavailable)
LEMO_MATERIALIZATION_NATIVE_TEXT(physical::InvalidPhysicalPlan)
// Fixed gRPC 1.76.0 / f5ffb68d: Status holds StatusCode and two owned strings
// (message and binary details), see grpcpp/impl/status.h. No gRPC call state.
LEMO_MATERIALIZATION_NATIVE_TEXT(RpcStatusError)
// NativeJob receipt any_cast and TaskSetManager::output_hashes.value().
// The exact standard exception classes carry no data fields.
LEMO_MATERIALIZATION_NATIVE_TEXT(std::bad_any_cast)
LEMO_MATERIALIZATION_NATIVE_TEXT(std::bad_optional_access)
#undef LEMO_MATERIALIZATION_NATIVE_TEXT

template<> struct ExternalPlanningNativeErrorQualification<std::filesystem::filesystem_error> {
    static bool allows(const std::filesystem::filesystem_error &original) {
        // libc++ filesystem_error owns two path values and its rendered text;
        // its error_code is safe here only for the actual native FS categories.
        const auto &category = original.code().category();
        return &category == &std::generic_category() || &category == &std::system_category();
    }
};
template<> struct ExternalPlanningNativeErrorQualification<std::future_error> {
    static bool allows(const std::future_error &original) {
        return &original.code().category() == &std::future_category();
    }
};
template<> struct ExternalPlanningNativeErrorQualification<std::ios_base::failure> {
    static bool allows(const std::ios_base::failure &original) {
        return &original.code().category() == &std::iostream_category();
    }
};
} // namespace lemo::catalyst

namespace lemo {
catalyst::PlanningFailure::Ptr capture_native_materialization_failure(
        execution::PlanningOwnerAccess &access, std::exception_ptr error) {
    if (!error) throw std::invalid_argument("materialization failure capture requires an actual exception");
    try { std::rethrow_exception(error); }
    catch (const catalyst::PlanningFailureSource &) {
        return catalyst::PlanningFailure::capture(access, std::move(error));
    }
    catch (const std::exception &original) {
        const auto &type = typeid(original);
#define LEMO_CAPTURE_MATERIALIZATION_NATIVE(Type) \
        if (type == typeid(Type)) { \
            auto witness = catalyst::PlanningNativeErrorWitness::certify<Type>(error); \
            return catalyst::PlanningFailure::capture_native(access, std::move(error), witness); \
        }
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(Cancelled)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(WorkerCapabilityError)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(NetworkError)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(RetryableNetworkError)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(WorkerBusy)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(DuckDBQueryError)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(ClusterQueryError)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(CachePartitionUnavailable)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(physical::InvalidPhysicalPlan)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(RpcStatusError)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(std::bad_any_cast)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(std::bad_optional_access)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(std::filesystem::filesystem_error)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(std::future_error)
        LEMO_CAPTURE_MATERIALIZATION_NATIVE(std::ios_base::failure)
#undef LEMO_CAPTURE_MATERIALIZATION_NATIVE
        // Exact builtins retain the existing low-level checks, including stock
        // system_error categories. This is never a std::exception base waiver.
        return catalyst::PlanningFailure::capture(access, std::move(error));
    }
}
} // namespace lemo
