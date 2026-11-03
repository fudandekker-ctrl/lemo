#pragma once
#include "cspark/plan/plan.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <fstream>
#include <sstream>

namespace cspark::test {
inline TaskSpec read_task_spec(const std::filesystem::path &path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) throw std::runtime_error("cannot read " + path.string());
    std::ostringstream text;
    text << in.rdbuf();
    if (in.bad()) throw std::runtime_error("cannot finish reading " + path.string());
    return decode_task_spec(text.str());
}
} // namespace cspark::test
