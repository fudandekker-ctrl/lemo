#pragma once

#include "lemo/plan/native_scalar.hpp"
#include <optional>

namespace lemo::binding_detail {
// Dispatch identities only. DuckDB chooses the overload, casts and result.
// Keep the PG tie-to-even adapter outside the public expression vocabulary.
enum class NumericOp { Abs, Round, RoundEven, Floor, Ceil, Trunc, Sqrt, Cbrt, Exp, Ln, Pow, Log, Log10, Sign, Mod };

struct NumericCall {
    NumericOp op;
    const ScalarContract &contract;
};

inline constexpr NumericCall numeric_calls[] = {
#define LEMO_MAP_NUMERIC(id, name, native, lo, hi, family) \
    {NumericOp::id, *scalar_detail::find(scalar_detail::common_contracts, name)},
    LEMO_MAPPED_NUMERIC_SCALARS(LEMO_MAP_NUMERIC)
#undef LEMO_MAP_NUMERIC
    {NumericOp::RoundEven, *scalar_detail::find(scalar_detail::native_only_contracts, "round_even")},
};

constexpr const ScalarContract &numeric_contract(NumericOp op) {
    for (const auto &call : numeric_calls)
        if (op == call.op) return call.contract;
    throw std::invalid_argument("unknown numeric operation");
}

constexpr const char *numeric_name(NumericOp op) { return numeric_contract(op).native_name; }

constexpr bool valid_numeric_aliases() {
    for (const auto &call : numeric_calls) {
        const auto &canonical = numeric_contract(call.op);
        const auto &entry = call.contract;
        if (!*entry.native_name || std::string_view(entry.native_name) != canonical.native_name ||
            entry.min_args != canonical.min_args || entry.max_args != canonical.max_args ||
            entry.family != canonical.family) return false;
    }
    return true;
}
static_assert(valid_numeric_aliases(), "inconsistent numeric aliases");

constexpr std::optional<NumericOp> numeric_operation(std::string_view name, size_t arity) {
    for (const auto &call : numeric_calls) {
        if (name != call.contract.name) continue;
        if (arity < call.contract.min_args || arity > call.contract.max_args)
            throw std::invalid_argument("native scalar function arity");
        if (call.op == NumericOp::Log && arity == 1) return NumericOp::Log10;
        return call.op;
    }
    return {};
}

inline constexpr int32_t default_round_scale = 0;
} // namespace lemo::binding_detail
