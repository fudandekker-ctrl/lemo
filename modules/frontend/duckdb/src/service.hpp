#pragma once
#include "lemo/common/query_partitions.h"
#include "lemo/transport/endpoint.hpp"
#include <csignal>
#include <filesystem>
#include <set>
#include <string>

namespace lemo::duckdb_frontend {
struct ServiceOptions {
    Endpoint listen, master;
    std::filesystem::path root;
    std::string role;
    std::set<std::string> sources;
    std::string managed_schema;
    uint32_t partitions = LEMO_QUERY_PARTITIONS_DEFAULT;
};
void serve(const ServiceOptions &options, const volatile std::sig_atomic_t &stopped);
} // namespace lemo::duckdb_frontend
