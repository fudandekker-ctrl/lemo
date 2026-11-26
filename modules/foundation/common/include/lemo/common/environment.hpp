#pragma once
#include "lemo/common/environment_lookup.h"
#include <stdexcept>
#include <string>

namespace lemo {
inline const char *get_environment(const char *name) {
    const auto result = lemo_environment_lookup(name);
    if (result.error) throw std::invalid_argument(std::string(result.error) + ": " + name);
    return result.value;
}
} // namespace lemo
