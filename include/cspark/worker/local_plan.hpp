#pragma once
#include "cspark/protocol/local_plan.hpp"
#include "cspark/executor/native_plan.hpp"

namespace cspark {
struct LocalInputBinding {
    uint32_t port = 0;
    std::vector<std::string> locations;
    bool empty = false;
};
// Build one declared output root on the task's own connection. Multiple output
// roots may repeat pure computation; this is not shared execution or caching.
DuckDBPlan bind_local_output(LocalPlan plan, std::vector<LocalInputBinding> inputs, uint32_t output_port);
} // namespace cspark
