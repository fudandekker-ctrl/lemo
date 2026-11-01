#pragma once
#include "cspark/protocol/task.hpp"
namespace cspark {
struct TaskInputBinding {
    uint32_t port = 0;
    std::vector<std::string> locations;
    bool empty = false;
    std::vector<std::optional<ParquetReadRange>> ranges = {};
};
} // namespace cspark
