#pragma once
#include "lemo/protocol/task.hpp"
#include <set>
namespace lemo {
struct TaskInputBinding {
    uint32_t port = 0;
    std::vector<std::string> locations;
    bool empty = false;
    StorageSchema parquet_read_schema = {}; // Empty retains strict physical matching.
    std::vector<std::optional<ParquetReadRange>> ranges = {};
    std::set<std::string> native_files;
};
} // namespace lemo
