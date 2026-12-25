#pragma once

#include <duckdb/common/types.hpp>
#include <array>

namespace duckdb { class Connection; }

namespace lemo::binding_detail {
// Persist a typed operation and the selected kernel. A catalog alias only
// changes the lookup spelling, never the semantic identity or policy table.
enum class ScalarId {
    Like, Substring, Round, Repeat, Instr, Replace, Trim,
    Ltrim, Rtrim, Lpad, Rpad, Left, Right, Reverse,
    ConcatWs, Remainder, Divide, IntegralDivide, LambdaIndex, EncodeUtf8, DecodeUtf8,
    Hex, Bin, MakeDate, Unhex, FullMatch, ReverseCodepoints, NormalizeDate,
    FormatDate,
    Count, Mod, Snapshot
};

// Parameter rules are indexed by logical slot, before any physical
// permutation or literal insertion. Casts stay visible to Catalyst.
enum class ScalarParameter { PlainText, IntegralAsBigInt };
enum class ScalarResult { PlainText, BigIntAsInteger };
struct ScalarSignature {
    std::array<ScalarParameter, 2> parameters;
    ScalarResult result;

    duckdb::LogicalType input_type(size_t slot) const {
        return parameters.at(slot) == ScalarParameter::IntegralAsBigInt
            ? duckdb::LogicalType::BIGINT : duckdb::LogicalType::VARCHAR;
    }
    duckdb::LogicalType native_result() const {
        return result == ScalarResult::BigIntAsInteger ? duckdb::LogicalType::BIGINT : duckdb::LogicalType::VARCHAR;
    }
    duckdb::LogicalType exposed_result() const {
        if (result == ScalarResult::BigIntAsInteger) return duckdb::LogicalType::INTEGER;
        return native_result();
    }
};

inline constexpr ScalarSignature position_signature{
    {ScalarParameter::PlainText, ScalarParameter::PlainText}, ScalarResult::BigIntAsInteger};

const ScalarSignature &mapped_scalar_signature(duckdb::Connection &, ScalarId, size_t arity);
} // namespace lemo::binding_detail
