#include "cspark/cli/native_materialization_failure.hpp"
#include "cspark/common/cancelled.hpp"
#include "cspark/worker/client.hpp"
#include "cspark/transport/grpc.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/master/query_service.hpp"
#include <filesystem>
#include <any>
#include <optional>
#include <future>
#include <ios>
#include <typeinfo>

namespace cspark::catalyst {
// All these exact project errors own only runtime_error text, plus the fields
// listed below. None adopts a user-controlled shared block or a callback.
#define CSPARK_MATERIALIZATION_NATIVE_TEXT(Type) \
template<> struct ExternalPlanningNativeErrorQualification<Type> { \
    static bool allows(const Type &) { return true; } \
};
CSPARK_MATERIALIZATION_NATIVE_TEXT(Cancelled)
CSPARK_MATERIALIZATION_NATIVE_TEXT(WorkerCapabilityError)
CSPARK_MATERIALIZATION_NATIVE_TEXT(NetworkError)
CSPARK_MATERIALIZATION_NATIVE_TEXT(RetryableNetworkError)
CSPARK_MATERIALIZATION_NATIVE_TEXT(WorkerBusy)
// phase enum and optional C API enum, with no engine object or owned pointer.
CSPARK_MATERIALIZATION_NATIVE_TEXT(DuckDBQueryError)
// The one extra field is its owned sqlstate string.
CSPARK_MATERIALIZATION_NATIVE_TEXT(ClusterQueryError)
// Fixed gRPC 1.76.0 / f5ffb68d: Status holds StatusCode and two owned strings
// (message and binary details), see grpcpp/impl/status.h. No gRPC call state.
CSPARK_MATERIALIZATION_NATIVE_TEXT(RpcStatusError)
// NativeJob receipt any_cast and TaskSetManager::output_hashes.value().
// The exact standard exception classes carry no data fields.
CSPARK_MATERIALIZATION_NATIVE_TEXT(std::bad_any_cast)
CSPARK_MATERIALIZATION_NATIVE_TEXT(std::bad_optional_access)
#undef CSPARK_MATERIALIZATION_NATIVE_TEXT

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
} // namespace cspark::catalyst

namespace cspark {
catalyst::PlanningFailure::Ptr capture_native_materialization_failure(
        execution::PlanningOwnerAccess &access, std::exception_ptr error) {
    if (!error) throw std::invalid_argument("materialization failure capture requires an actual exception");
    try { std::rethrow_exception(error); }
    catch (const catalyst::PlanningFailureSource &) {
        return catalyst::PlanningFailure::capture(access, std::move(error));
    }
    catch (const std::exception &original) {
        const auto &type = typeid(original);
#define CSPARK_CAPTURE_MATERIALIZATION_NATIVE(Type) \
        if (type == typeid(Type)) { \
            auto witness = catalyst::PlanningNativeErrorWitness::certify<Type>(error); \
            return catalyst::PlanningFailure::capture_native(access, std::move(error), witness); \
        }
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(Cancelled)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(WorkerCapabilityError)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(NetworkError)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(RetryableNetworkError)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(WorkerBusy)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(DuckDBQueryError)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(ClusterQueryError)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(RpcStatusError)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(std::bad_any_cast)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(std::bad_optional_access)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(std::filesystem::filesystem_error)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(std::future_error)
        CSPARK_CAPTURE_MATERIALIZATION_NATIVE(std::ios_base::failure)
#undef CSPARK_CAPTURE_MATERIALIZATION_NATIVE
        // Exact builtins retain the existing low-level checks, including stock
        // system_error categories. This is never a std::exception base waiver.
        return catalyst::PlanningFailure::capture(access, std::move(error));
    }
}
} // namespace cspark
