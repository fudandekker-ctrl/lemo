#pragma once
#include "lemo/worker/task_input.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/worker/shuffle_io.hpp"
namespace lemo::worker_detail {
std::vector<OutputFile> preserve_table_input(const TaskSpec &,const std::vector<TaskInputBinding> &,
    DuckDBExecutor &,const std::filesystem::path &,const std::filesystem::path &,
    std::vector<std::string> *,std::vector<MaterializedShuffleBlock> *);
}
