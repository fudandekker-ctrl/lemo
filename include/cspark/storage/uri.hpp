#pragma once
#include <string>

namespace cspark {
// Pure configuration/URI validation; no engine, network or file creation.
std::string query_result_storage_root();
void validate_object_uri(const std::string &uri);
void validate_s3_uri(const std::string &uri);
} // namespace cspark
