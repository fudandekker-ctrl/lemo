#pragma once
#include <string>
namespace cspark {
struct QueryStatus {
    std::string id, state, phase, sqlstate, message;
};
std::string encode_query_status(const QueryStatus &status);
QueryStatus decode_query_status(const std::string &wire);
} // namespace cspark
