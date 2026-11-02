#pragma once
#include "cspark/plan/plan.hpp"
#include "cspark/protocol/task.hpp"
#include "cspark/storage/immutable_file.hpp"
#include <fstream>
#include <sstream>

namespace cspark::test {
// Inspect diagnostic artifacts without providing a production disk execution path.
inline ExecutionPlan load_plan(const std::filesystem::path &path, const std::string &expected_query_id) {
    constexpr size_t max_bytes = 8 * 1024 * 1024;
    const auto require = [](bool ok, const char *message) {
        if (!ok) throw std::runtime_error(std::string("saved plan fixture: ") + message);
    };
    require(std::filesystem::file_size(path) <= max_bytes, "checkpoint too large");
    const auto before = fingerprint_local_file(path);
    require(before.bytes <= max_bytes, "checkpoint too large");
    std::ifstream in(path, std::ios::binary);
    std::string text(static_cast<size_t>(before.bytes), '\0');
    in.read(text.data(), static_cast<std::streamsize>(text.size()));
    require(bool(in) && in.peek() == std::char_traits<char>::eof(), "checkpoint size changed");
    const auto after = fingerprint_local_file(path);
    require(before.bytes == after.bytes && before.sha256 == after.sha256, "checkpoint changed while reading");
    return decode_plan(text, expected_query_id);
}

inline TaskSpec read_task_spec(const std::filesystem::path &path) {
    std::ifstream in(path, std::ios::binary);
    if (!in) throw std::runtime_error("cannot read " + path.string());
    std::ostringstream text;
    text << in.rdbuf();
    if (in.bad()) throw std::runtime_error("cannot finish reading " + path.string());
    return decode_task_spec(text.str());
}
} // namespace cspark::test
