#pragma once
#include "cspark/storage/uri.hpp"
#include "cspark/executor/executor.hpp"
#include <filesystem>

namespace cspark {
void configure_httpfs(DuckDBExecutor &executor, const std::filesystem::path &extension_directory = {});
// Uses process-local configuration; credentials never enter plans or protocols.
void configure_s3(DuckDBExecutor &executor, const std::filesystem::path &extension_directory = {});
} // namespace cspark
