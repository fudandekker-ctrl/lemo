#pragma once
#include "lemo/common/environment_lookup.h"
#include <stdexcept>
#include <string>

namespace lemo {
inline const char *get_environment(const char *name) {
    const auto result = lemo_environment_lookup(name);
    if (result.retired_suffix)
        throw std::invalid_argument(std::string("retired environment setting LEMO_") + result.retired_suffix +
            "; use LEMO_" + result.replacement_suffix);
    if (result.error) throw std::invalid_argument(std::string(result.error) + ": " + name);
    return result.value;
}
} // namespace lemo
