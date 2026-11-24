#pragma once
#include "cspark/catalyst/analysis/planning_failure.hpp"
#include "cspark/catalyst/analysis/planning_native_error.hpp"
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/exception/conversion_exception.hpp>
#include <stdexcept>
#include <typeinfo>

namespace cspark::catalyst {
// Fixed DuckDB 2.0.0 exception.hpp:98-154 and conversion_exception.hpp:16-35:
// both exact classes have only std::runtime_error's owned message. The
// extra-info map is encoded into that message in exception.cpp:20-49; neither
// error retains the original map, LogicalType, Connection or query object.
// Qualification examines the original thrown object, never a copied base.
template<> struct ExternalPlanningNativeErrorQualification<duckdb::Exception> {
    static bool allows(const duckdb::Exception &error) {
        return typeid(error) == typeid(duckdb::Exception) &&
            duckdb::ErrorData(error).Type() == duckdb::ExceptionType::CONVERSION;
    }
};
template<> struct ExternalPlanningNativeErrorQualification<duckdb::ConversionException> {
    static bool allows(const duckdb::ConversionException &error) {
        return typeid(error) == typeid(duckdb::ConversionException) &&
            duckdb::ErrorData(error).Type() == duckdb::ExceptionType::CONVERSION;
    }
};
} // namespace cspark::catalyst

namespace cspark {
// Direct native casts throw ConversionException. ErrorData::Throw rethrows an
// exact Exception carrying the same CONVERSION category (error_data.cpp:84-91).
// Unknown derived/nested errors and other categories are not certified and
// propagate unchanged; a new native domain requires its own reviewed policy.
inline catalyst::PlanningFailureHandle capture_native_conversion_cause(
        execution::PlanningOwnerAccess &access, std::exception_ptr error) {
    if (!error) throw std::invalid_argument("missing native conversion cause");
    try { std::rethrow_exception(error); }
    catch (const duckdb::Exception &original) {
        if (typeid(original) == typeid(duckdb::Exception)) {
            const auto witness = catalyst::PlanningNativeErrorWitness::certify<duckdb::Exception>(error);
            return catalyst::PlanningFailure::export_handle(access,
                catalyst::PlanningFailure::capture_native(access, error, witness));
        }
        if (typeid(original) == typeid(duckdb::ConversionException)) {
            const auto witness = catalyst::PlanningNativeErrorWitness::certify<duckdb::ConversionException>(error);
            return catalyst::PlanningFailure::export_handle(access,
                catalyst::PlanningFailure::capture_native(access, error, witness));
        }
        throw;
    }
}
} // namespace cspark
