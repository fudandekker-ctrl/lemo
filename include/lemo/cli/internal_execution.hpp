#pragma once
#include "lemo/plan/plan.hpp"
namespace lemo {
void append_internal_table_sink(ExecutionPlan &, const Schema &);
bool run_internal_cli(int argc, char **argv);
}
