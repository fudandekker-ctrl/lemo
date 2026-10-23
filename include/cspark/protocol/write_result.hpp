#pragma once
#include <string>
#include <cstdint>
namespace cspark {
struct WriteResult {
    std::string operation, table_id, metadata;
    uint64_t rows = 0;
    int64_t revision = 0;
};
std::string encode_write_result(const WriteResult &);
WriteResult decode_write_result(const std::string &);
} // namespace cspark
