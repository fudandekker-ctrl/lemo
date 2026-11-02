#pragma once
#include "cspark/native_planning/fragment.hpp"

namespace cspark {
inline constexpr const char *native_state_pack = "cspark_native_state_pack_v1";
inline constexpr const char *native_state_unpack = "cspark_native_state_unpack_v1";
inline constexpr const char *native_value_pack = "cspark_native_value_pack_v1";
inline constexpr const char *native_value_unpack = "cspark_native_value_unpack_v1";
// Private lossless envelopes: aggregate states, wide integers and recursively
// canonical STRUCTs; excludes floating/collated fields and other nested types.
bool native_value_codec_type(const duckdb::LogicalType &type);
std::string native_value_type_identity(const duckdb::LogicalType &type);
// Full serialized type identity; display names omit aggregate function/type parameters.
std::string native_state_type_identity(const duckdb::LogicalType &type);
void register_native_state_functions(duckdb::Connection &connection);
bool native_partial_aggregate(duckdb::LogicalOperator &op);
bool native_state_fragment(duckdb::LogicalOperator &op);
}
