#pragma once
#include <string>

namespace cspark {
void validate_object_uri(const std::string &uri);
void validate_s3_uri(const std::string &uri);
} // namespace cspark
