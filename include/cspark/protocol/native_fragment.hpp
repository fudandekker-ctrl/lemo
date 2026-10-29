#pragma once
#include "cspark/common/schema.hpp"
#include <cstdint>
#include <string>
#include <vector>

namespace cspark {
enum class NativePartitionScope { Single, RowLocal, HashJoin, HashAggregate, PartialAggregate, HashJoinAggregate };
struct NativeHashKey {
    uint32_t port = 0, field = 0;
};
inline bool operator==(const NativeHashKey &a, const NativeHashKey &b) {
    return a.port == b.port && a.field == b.field;
}
struct NativePartitionContract {
    NativePartitionScope scope = NativePartitionScope::Single;
    std::vector<NativeHashKey> keys;
};
inline bool operator==(const NativePartitionContract &a, const NativePartitionContract &b) {
    return a.scope == b.scope && a.keys == b.keys;
}
inline constexpr const char *native_fragment_build_id =
    "duckdb-v2.0.0:7e89053255046bfb26afbd7f524a2fb84df7dbef496aa911ea35e4a1182fdc00:cspark-native-1";
struct NativeTaskSource {
    uint32_t port = 0;
    std::string identity;
    Schema schema;
};
// Values only: no DuckDB objects or execution locations in the native computation contract.
struct NativeTaskFragment {
    uint32_t format_version = 1;
    std::string engine_version;
    std::string build_id;
    std::string payload;
    std::vector<NativeTaskSource> sources;
    Schema output_schema;
    NativePartitionContract partitioning = {};
};
uint32_t native_task_protocol(const NativeTaskFragment &fragment);
void validate_native_task_fragment(const NativeTaskFragment &fragment);
std::string encode_native_task_fragment(const NativeTaskFragment &fragment);
NativeTaskFragment decode_native_task_fragment(const std::string &text);
} // namespace cspark
