#include "cspark/common/query_trace.h"
#include <cstdlib>
#include <cstring>

namespace {
thread_local int trace_decision = -1;
}
extern "C" int cspark_query_trace_exchange(int enabled) {
    const int previous = trace_decision;
    trace_decision = enabled < 0 ? -1 : (enabled != 0);
    return previous;
}
extern "C" int cspark_query_trace_enabled(void) {
    if (trace_decision >= 0) return trace_decision;
    const char *value = std::getenv("CSPARK_QUERY_TRACE");
    return value && std::strcmp(value, "1") == 0;
}
