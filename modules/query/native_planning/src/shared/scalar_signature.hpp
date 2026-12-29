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

inline constexpr char trim_space[] = " ";

// The public text length and position aliases expose INTEGER. This cast
// belongs outside the native call, including when nested in another call.
inline duckdb::LogicalType text_result_type() { return duckdb::LogicalType::INTEGER; }

// Only the ingress can materialize casts. The probe preserves DuckDB
// literal binding classes without evaluating a Catalyst expression.
using ScalarBindingType = std::function<duckdb::LogicalType(size_t)>;
std::vector<duckdb::LogicalType> mapped_scalar_inputs(duckdb::Connection &, ScalarId,
    const std::vector<catalyst::AnnotatedType> &, const ScalarBindingType &);
} // namespace lemo::binding_detail
