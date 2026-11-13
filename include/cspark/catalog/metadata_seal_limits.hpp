#pragma once
#include <cstddef>

namespace cspark {
inline constexpr std::size_t metadata_seal_file_limit = 10000;
inline constexpr std::size_t metadata_seal_selection_limit = 1024 * 1024;
inline constexpr std::size_t metadata_seal_request_limit = 8 * 1024 * 1024;
}
