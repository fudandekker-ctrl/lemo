#pragma once
#include "lemo/plan/native_optimizer.hpp"
#include <string>
namespace duckdb { struct DBConfig; }
namespace lemo {
void set_native_optimizer_rule(NativeOptimizerOptions &, const std::string &name, bool enabled);
void configure_native_planning_kernel(duckdb::DBConfig &);
} // namespace lemo
