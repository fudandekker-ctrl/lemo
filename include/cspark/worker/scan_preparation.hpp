#pragma once
#include "cspark/common/schema.hpp"
#include <cstdint>
#include <string>
#include <vector>

namespace cspark {
// Worker-local, verified auxiliary input. Locations are private scan bindings,
// not a new wire codec or an output selection authority.
struct PreparedScanKeyDomain {
    uint32_t target_port = 0, target_column = 0, key_column = 0;
    Schema schema;
    std::vector<std::string> locations;
    bool empty = false;
};
} // namespace cspark
