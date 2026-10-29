#pragma once
#include "cspark/plan/native_optimizer.hpp"
#include <string>
namespace duckdb { struct DBConfig; }
namespace cspark {
void set_native_optimizer_rule(NativeOptimizerOptions &, const std::string &name, bool enabled);
void apply_native_optimizer_options(duckdb::DBConfig &, const NativeOptimizerOptions &, bool preserve_right_build);
std::string describe_native_optimizer_options(const NativeOptimizerOptions &, bool preserve_right_build);
} // namespace cspark
