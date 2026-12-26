#pragma once

#include <optional>
#include <string>

namespace lemo {
namespace catalyst { class NativeScalarFunction; }

// Planning diagnostics for qualified definitions. Not a cache key: exact
// types, semantic arguments, engine build and frozen settings still matter.
enum class NativeScalarKernel {
    Template, RuntimePrecision, FrozenPrecision,
    IntegralError, IntegralNull, DecimalError, DecimalNull,
    FloatingError, FloatingNull, FloatingIEEE, GuardedFloatingError, GuardedFloatingNull,
    LambdaIndexSubtractOne, LambdaIndexDirect, Catalog, Expression, Aggregate
};
struct NativeScalarSelection {
    std::string logical_name;
    std::string native_name;
    NativeScalarKernel kernel;
};
std::optional<NativeScalarSelection> native_scalar_selection(const catalyst::NativeScalarFunction &);
} // namespace lemo
