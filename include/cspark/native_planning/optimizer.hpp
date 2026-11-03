#pragma once
#include "cspark/plan/native_optimizer.hpp"
#include <string>
#include <set>
namespace duckdb { struct DBConfig; }
namespace cspark {
void set_native_optimizer_rule(NativeOptimizerOptions &, const std::string &name, bool enabled);
std::set<NativeOptimizerRule> disabled_native_optimizer_rules(const NativeOptimizerOptions &);
void apply_native_optimizer_options(duckdb::DBConfig &, const NativeOptimizerOptions &);
} // namespace cspark
