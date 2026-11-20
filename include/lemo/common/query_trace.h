#pragma once
#include "lemo/common/environment_lookup.h"
#include <string.h>

/* Process-wide switch for RPC boundary observation. Default is disabled. */
static inline int lemo_query_trace_enabled(void) {
    const LemoEnvironmentValue setting = lemo_environment_lookup("LEMO_QUERY_TRACE_ENABLED");
    const char *value = setting.error ? NULL : setting.value;
    return value && strcmp(value, "1") == 0;
}
