#pragma once
#include "lemo/storage/file_io.hpp"
#include <vector>

namespace lemo {
// Conservative v2 reachability through the supplied FileIO: includes all snapshots, manifest entries
// (also deleted entries), statistics objects and recursively retained metadata logs.
// Returns canonical sorted URIs or fails; never substitutes an empty set on error.
std::vector<std::string> collect_iceberg_references(const std::string &metadata_uri,
    const std::string &table_id, const std::filesystem::path &extension_directory, const FileIO &io);
} // namespace lemo
