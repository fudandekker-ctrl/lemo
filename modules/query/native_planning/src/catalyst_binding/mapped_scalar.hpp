#pragma once

#include "lemo/native_planning/scalar_selection.hpp"
#include "scalar_arguments.hpp"
#include "scalar_behavior.hpp"
#include "../shared/scalar_signature.hpp"
#include <duckdb/function/function_set.hpp>

namespace lemo {
struct NativeExpressionSnapshot;
namespace binding_detail {
inline constexpr ScalarBehavior strict_infallible{
    duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING, duckdb::FunctionStability::CONSISTENT,
    duckdb::FunctionErrors::CANNOT_ERROR, ScalarFolding::ConstantInputs};
inline constexpr ScalarBehavior strict_fallible{
    duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING, duckdb::FunctionStability::CONSISTENT,
    duckdb::FunctionErrors::CAN_THROW_RUNTIME_ERROR, ScalarFolding::ConstantInputs};

template<auto Factory>
duckdb::ScalarFunctionSet single_function_family() {
    return duckdb::ScalarFunctionSet(Factory());
}

// CONCAT_WS and REGEXP_FULL_MATCH carry native bind data. Compare
// the restored template with a fresh binding in the frozen environment.
enum class ScalarBindData { None, CompareNative };
enum class ScalarFamilyCheck { Complete, SelectedOverload };
struct MappedScalar {
    duckdb::ScalarFunctionSet (*family)();
    ScalarSignature signature;
    binding_detail::ScalarBehavior behavior;
    ScalarArgumentMap arguments = {};
    bool require_empty_collation = false;
    ScalarBindData bind_data = ScalarBindData::None;
    ScalarFamilyCheck family_check = ScalarFamilyCheck::Complete;

    duckdb::unique_ptr<duckdb::Expression> bind(duckdb::Connection &, const char *, ScalarInputs) const;
    void qualify(const duckdb::Expression &, size_t arity, bool is_template,
        const std::vector<catalyst::AnnotatedType> *prepared = nullptr) const;
};

// Dedicated Catalyst nodes own their logical annotations, collation and
// implicit casts. The mapped signature describes the actual kernel slots.
struct FixedScalar {
    const char *name;
    MappedScalar mapped;

    template<class Id>
    constexpr bool valid_for(Id) const {
        return name && *name && mapped.family && mapped.signature.valid() &&
            mapped.arguments.identity() && !mapped.signature.variadic() && mapped.behavior.valid() &&
            mapped.bind_data == ScalarBindData::None;
    }
    NativeScalarSelection selection(const char *logical) const {
        return {logical, std::string("main.") + name, NativeScalarKernel::Catalog};
    }
    duckdb::unique_ptr<duckdb::Expression> bind_slots(duckdb::Connection &,
        const std::vector<catalyst::AnnotatedType> &) const;
};

bool direct_slots(const duckdb::Expression &, size_t arity);
duckdb::unique_ptr<duckdb::Expression> restore_fixed_scalar(duckdb::Connection &,
    const FixedScalar &, const std::vector<catalyst::AnnotatedType> &, const NativeExpressionSnapshot &,
    bool direct, bool propagates_nulls);

} // namespace binding_detail
} // namespace lemo
