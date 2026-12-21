#pragma once
#include <stdint.h>

/* Shared query budget for PG, submission and planning. File counts and
 * table partition values have independent bounds. */
#define LEMO_QUERY_PARTITIONS_MIN 1
#define LEMO_QUERY_PARTITIONS_MAX 4096
#define LEMO_QUERY_PARTITIONS_DEFAULT 2

#ifdef __cplusplus
namespace lemo {
inline constexpr bool valid_query_partitions(uint32_t count) {
    return count >= LEMO_QUERY_PARTITIONS_MIN && count <= LEMO_QUERY_PARTITIONS_MAX;
}
inline constexpr const char *query_partitions_error = "query_partitions must be in 1..4096";
}
#endif
