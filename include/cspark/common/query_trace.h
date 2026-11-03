#pragma once
#include <stdlib.h>
#include <string.h>

/* One process-wide switch for optional performance diagnostics. Output location
 * is configuration, never an implicit enable switch. Also usable by PG C. */
static inline int cspark_query_trace_enabled(void) {
    const char *value = getenv("CSPARK_QUERY_TRACE");
    return value && strcmp(value, "1") == 0;
}

static inline const char *cspark_query_trace_directory(void) {
    const char *value = getenv("CSPARK_QUERY_TRACE_DIR");
    return value && *value ? value : "cspark-traces";
}
