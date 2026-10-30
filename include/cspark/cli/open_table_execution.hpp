#pragma once
#include "cspark/protocol/task.hpp"
#include <atomic>
namespace cspark {
bool run_open_table_admin(int argc, char **argv);
void write_native_table(const std::filesystem::path &, const TaskIdentity &, const std::string &, const std::atomic<bool> *);
}
