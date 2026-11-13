#pragma once
#include "cspark/protocol/task.hpp"
#include <set>
namespace cspark {
struct TaskInputBinding {
    uint32_t port = 0;
    std::vector<std::string> locations;
    bool empty = false;
    Schema parquet_read_schema = {}; // Empty retains strict physical matching.
    std::vector<std::optional<ParquetReadRange>> ranges = {};
    std::set<std::string> native_files;
};
} // namespace cspark
