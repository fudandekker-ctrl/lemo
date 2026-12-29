#pragma once

#include <duckdb/common/types.hpp>
#include "lemo/catalyst/expressions/struct_field.hpp"
#include <functional>
#include <stdexcept>
#include <string>
#include <string_view>
#include "lemo/common/expression.hpp"
#include "lemo/common/sql_dialect.hpp"
#include <vector>

namespace duckdb { class Connection; }

namespace lemo::binding_detail {
// Persist a typed operation and the selected kernel. A catalog alias only
// changes the lookup spelling, never the semantic identity or policy table.
enum class ScalarId {
    Like, Substring, Round, Repeat, Instr, Replace, Trim,
    Ltrim, Rtrim, Lpad, Rpad, Left, Right, Reverse,
    ConcatWs, Remainder, Divide, IntegralDivide, LambdaIndex, EncodeUtf8, DecodeUtf8,
    Hex, Bin, MakeDate, Unhex, FullMatch, ReverseCodepoints, NormalizeDate,
    FormatDate, NotLike,
    Count, Mod, Snapshot
};

// The scalar family and its native signature belong to DuckDB. The adapter
// chooses the public spelling/width and the subset exposed by the dialect.
struct TextMeasure {
    const char *native_name;
    duckdb::LogicalTypeId input;
};

inline constexpr char trim_space[] = " ";
inline constexpr const char *text_length_name(TextLengthPolicy policy) {
    return policy == TextLengthPolicy::CharLength ? "char_length" : "length";
}
inline TextMeasure text_measure(const ScalarContract &contract, bool blob, TextLengthPolicy policy) {
    using Type = duckdb::LogicalTypeId;
    const std::string_view name(contract.name);
    if (!blob && (name == "length" || name == "char_length")) return {text_length_name(policy), Type::VARCHAR};
    if (!blob) return {contract.native_name, Type::VARCHAR};
    if (name == "length" || name == "octet_length") return {"octet_length", Type::BLOB};
    if (name == "bit_length") return {contract.native_name, Type::BLOB};
    throw std::invalid_argument("text length requires VARCHAR or an admitted BLOB overload");
}

// The public text length and position aliases expose INTEGER. This cast
// belongs outside the native call, including when nested in another call.
inline duckdb::LogicalType text_result_type() { return duckdb::LogicalType::INTEGER; }

// Only the ingress can materialize casts. The probe preserves DuckDB
// literal binding classes without evaluating a Catalyst expression.
using ScalarBindingType = std::function<duckdb::LogicalType(size_t)>;
std::vector<duckdb::LogicalType> mapped_scalar_inputs(duckdb::Connection &, ScalarId,
    const std::vector<catalyst::AnnotatedType> &, const ScalarBindingType &);
} // namespace lemo::binding_detail
