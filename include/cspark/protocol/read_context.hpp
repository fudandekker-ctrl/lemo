#pragma once
#include <string>
#include <vector>
namespace cspark {
// Opaque, validated by the plan module at either endpoint. No physical paths.
std::string encode_read_context(const std::vector<std::string> &source_bindings);
std::vector<std::string> decode_read_context(const std::string &wire);
} // namespace cspark
