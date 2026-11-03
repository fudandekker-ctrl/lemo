#pragma once
#include <stdlib.h>
#include <string.h>

/* Process-wide switch for RPC boundary observation. Default is disabled. */
static inline int cspark_query_trace_enabled(void) {
    const char *value = getenv("CSPARK_QUERY_TRACE");
    return value && strcmp(value, "1") == 0;
}
