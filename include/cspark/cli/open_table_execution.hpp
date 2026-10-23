#pragma once
#include "cspark/protocol/task.hpp"
#include <atomic>
namespace cspark {
void write_native_table(const std::filesystem::path &, const TaskIdentity &, const std::string &, const std::atomic<bool> *);
// Optional local prototypes, composed outside frontend/master/Worker cores.
bool run_open_table_cli(int argc, char **argv);
}
