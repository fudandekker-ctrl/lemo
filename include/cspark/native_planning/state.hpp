#pragma once
#include "cspark/native_planning/fragment.hpp"

namespace cspark {
inline constexpr const char *native_state_pack = "cspark_native_state_pack_v1";
inline constexpr const char *native_state_unpack = "cspark_native_state_unpack_v1";
void register_native_state_functions(duckdb::Connection &connection);
bool native_partial_aggregate(duckdb::LogicalOperator &op);
bool native_state_fragment(duckdb::LogicalOperator &op);
}
