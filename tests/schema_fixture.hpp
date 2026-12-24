#pragma once
#include "lemo/common/schema.hpp"

namespace lemo {
// Explicit demo schemas for fixed fixtures; never a production source default.
inline LogicalSchema raw_schema() { return {{1, "user_id", {}}, {2, "amount", {}}}; }
inline LogicalSchema partial_sum_schema() { return {{1, "user_id", {}}, {2, "partial_sum", {LogicalTypeId::Decimal, 38, 0}}}; }
inline LogicalSchema total_schema() { return {{1, "user_id", {}}, {2, "total", {LogicalTypeId::Decimal, 38, 0}}}; }
} // namespace lemo
