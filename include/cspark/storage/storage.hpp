#pragma once
#include "cspark/executor/executor.hpp"
#include <filesystem>

namespace cspark {
void validate_object_uri(const std::string &uri);
void configure_httpfs(DuckDBExecutor &executor, const std::filesystem::path &extension_directory = {});
void validate_s3_uri(const std::string &uri);
// Uses process-local configuration; credentials never enter plans or protocols.
void configure_s3(DuckDBExecutor &executor, const std::filesystem::path &extension_directory = {});
} // namespace cspark
