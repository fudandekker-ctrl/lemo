#pragma once
#include "cspark/common/schema.hpp"

namespace cspark {
// Explicit demo schemas for fixed fixtures; never a production source default.
inline Schema raw_schema() { return {{1, "user_id", {}}, {2, "amount", {}}}; }
inline Schema partial_sum_schema() { return {{1, "user_id", {}}, {2, "partial_sum", {TypeKind::Decimal, 38, 0}}}; }
inline Schema total_schema() { return {{1, "user_id", {}}, {2, "total", {TypeKind::Decimal, 38, 0}}}; }
} // namespace cspark
