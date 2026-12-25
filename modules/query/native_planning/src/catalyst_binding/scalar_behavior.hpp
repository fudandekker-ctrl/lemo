#pragma once

#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <stdexcept>

namespace lemo::binding_detail {
enum class ScalarFolding { Disabled, ConstantInputs };

// Requirements on the selected kernel, independent of the user expressions
// passed to it. The template's reference slots are themselves non-foldable.
struct ScalarBehavior {
    duckdb::FunctionNullHandling nulls;
    duckdb::FunctionStability stability;
    duckdb::FunctionErrors errors;
    ScalarFolding folding;

    constexpr ScalarBehavior(duckdb::FunctionNullHandling nulls, duckdb::FunctionStability stability,
            duckdb::FunctionErrors errors, ScalarFolding folding)
        : nulls(nulls), stability(stability), errors(errors), folding(folding) {}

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
} // namespace lemo::binding_detail
