#include "lemo/common/query_trace.h"
#include "lemo/common/environment_lookup.h"
#include <cstring>

namespace {
thread_local int trace_decision = -1;
}
extern "C" int lemo_query_trace_exchange(int enabled) {
    const int previous = trace_decision;
    trace_decision = enabled < 0 ? -1 : (enabled != 0);
    return previous;
}
extern "C" int lemo_query_trace_enabled(void) {
    if (trace_decision >= 0) return trace_decision;
    const auto setting = lemo_environment_lookup("LEMO_QUERY_TRACE_ENABLED");
    const char *value = setting.error ? nullptr : setting.value;
    return value && std::strcmp(value, "1") == 0;
}
