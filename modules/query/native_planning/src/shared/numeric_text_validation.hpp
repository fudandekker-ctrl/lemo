#pragma once

#include <string_view>

namespace lemo {

inline const char *numeric_text_validation_pattern(std::string_view name) {
    if (name == "is_integer_text") return "[+-]?[0-9]+";
    if (name == "is_fixed_point_text") return R"([+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+))";
    if (name == "is_floating_point_text") {
        return R"([+-]?(?:[0-9]+(?:\.[0-9]*)?|\.[0-9]+)(?:[eE][+-]?[0-9]+)?|[+-]?(?i:inf(?:inity)?)|(?i:nan)|[+-]NaN)";
    }
    return nullptr;
}

} // namespace lemo
