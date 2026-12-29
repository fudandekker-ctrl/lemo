#pragma once

#include "lemo/common/scalar_contracts.hpp"
#include "lemo/common/sql_dialect.hpp"
#include <duckdb/common/types.hpp>

namespace lemo::binding_detail {
// Only the descriptor name is a lookup key. Native spellings such as
// strlen and date_part do not grant access to their catalog overloads.
enum class AdaptedOp {
#define LEMO_CALL_ID(id, name, native, lo, hi, family) id,
    LEMO_ADAPTED_SCALAR_CALLS(LEMO_CALL_ID)
#undef LEMO_CALL_ID
    ConcatOperator
};

struct AdaptedCall {
    AdaptedOp op;
    const ScalarContract &contract;
};
inline constexpr AdaptedCall adapted_calls[] = {
#define LEMO_CALL_ENTRY(id, name, native, lo, hi, family) \
    {AdaptedOp::id, *scalar_detail::find(scalar_detail::common_contracts, name)},
    LEMO_ADAPTED_SCALAR_CALLS(LEMO_CALL_ENTRY)
#undef LEMO_CALL_ENTRY
    {AdaptedOp::ConcatOperator, *scalar_detail::find(scalar_detail::common_contracts, LEMO_CONCAT_OPERATOR_NAME)},
};

constexpr const ScalarContract &adapted_contract(AdaptedOp op) {
    return adapted_calls[static_cast<size_t>(op)].contract;
}

constexpr const AdaptedCall *adapted_call(std::string_view name, size_t arity) {
    for (const auto &call : adapted_calls) {
        if (name != call.contract.name) continue;
        if (arity < call.contract.min_args || arity > call.contract.max_args)
            throw std::invalid_argument("native scalar function arity");
        return &call;
    }
    return nullptr;
}

// DuckDB measures characters and bytes with different overloads. Only
// LENGTH, OCTET_LENGTH and BIT_LENGTH admit an explicit BLOB input.
struct TextMeasure {
    const char *native_name;
    duckdb::LogicalTypeId input;
    bool cast_to_integer;
};
constexpr TextMeasure text_measure(AdaptedOp op, bool blob, TextLengthPolicy policy) {
    using Type = duckdb::LogicalTypeId;
    using Op = AdaptedOp;
    if (blob) {
        if (op == Op::Length || op == Op::OctetLength)
            return {adapted_contract(Op::OctetLength).name, Type::BLOB, true};
        if (op == Op::BitLength) return {adapted_contract(op).native_name, Type::BLOB, true};
        throw std::invalid_argument("text length requires VARCHAR or an admitted BLOB overload");
    }
    if (op == Op::Length || op == Op::CharLength) {
        const auto spelling = policy == TextLengthPolicy::CharLength ? Op::CharLength : Op::Length;
        return {adapted_contract(spelling).name, Type::VARCHAR, true};
    }
    if (adapted_contract(op).family != ScalarFamily::TextMeasure)
        throw std::invalid_argument("expected a text measurement");
    return {adapted_contract(op).native_name, Type::VARCHAR, op != Op::Ascii};
}
} // namespace lemo::binding_detail
