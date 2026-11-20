#pragma once
#ifdef __cplusplus
extern "C" {
#endif
/* Scoped decisions override the legacy process default. -1 restores that
 * default; 0/1 are explicit off/on. Returns the previous thread decision. */
int cspark_query_trace_exchange(int enabled);
int cspark_query_trace_enabled(void);
#ifdef __cplusplus
}
#endif
