#pragma once
namespace cspark {
// Fixed native computation ABI shared by expression definitions and Task fragments.
// Changing the value requires the owning dependency/fragment migration procedure.
inline constexpr const char *native_engine_build_id =
    "duckdb-v2.0.0:7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00:cspark-native-20";
}
