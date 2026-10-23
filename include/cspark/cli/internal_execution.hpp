#pragma once
#include "cspark/plan/plan.hpp"
namespace cspark {
void append_internal_table_sink(ExecutionPlan &, const Schema &);
bool run_internal_cli(int argc, char **argv);
}
