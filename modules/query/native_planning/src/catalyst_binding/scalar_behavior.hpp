#pragma once

#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <stdexcept>

namespace lemo::binding_detail {
enum class ScalarFolding { Disabled, ConstantInputs };
enum class ScalarErrorGuard { Native, MayThrow };

// Requirements on the selected kernel, independent of the user expressions
// passed to it. The template's reference slots are themselves non-foldable.
struct ScalarBehavior {
    duckdb::FunctionNullHandling nulls;
    duckdb::FunctionStability stability;
    duckdb::FunctionErrors errors;
    ScalarFolding folding;
    ScalarErrorGuard guard;

    constexpr ScalarBehavior(duckdb::FunctionNullHandling nulls, duckdb::FunctionStability stability,
            duckdb::FunctionErrors errors, ScalarFolding folding,
            ScalarErrorGuard guard = ScalarErrorGuard::Native)
        : nulls(nulls), stability(stability), errors(errors), folding(folding), guard(guard) {}

    constexpr bool propagates_nulls() const {
        return nulls == duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING;
    }
    constexpr bool allows_folding() const { return folding == ScalarFolding::ConstantInputs; }
    constexpr bool valid() const {
        return !allows_folding() || stability == duckdb::FunctionStability::CONSISTENT;
    }

    void qualify(const duckdb::BoundFunctionExpression &expression) const {
        const auto &function = expression.Function();
        if (!valid() || function.GetNullHandling() != nulls || function.GetStability() != stability ||
                function.GetErrorMode() != errors)
            throw std::invalid_argument("physical scalar behavior differs from the native overload");
    }
};

// DuckDB 2.0.0 reports CANNOT_ERROR but rejects malformed escape
// strings and dangling escapes during evaluation. Preserve those errors.
inline constexpr ScalarBehavior pattern_behavior{
    duckdb::FunctionNullHandling::DEFAULT_NULL_HANDLING, duckdb::FunctionStability::CONSISTENT,
    duckdb::FunctionErrors::CANNOT_ERROR, ScalarFolding::ConstantInputs, ScalarErrorGuard::MayThrow};
} // namespace lemo::binding_detail
