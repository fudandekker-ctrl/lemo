#pragma once
#include "lemo/rdd/call_site.hpp"
#include <string>

namespace lemo::test {
// Semantic fixtures need an origin, while stack collection has dedicated tests.
inline util::CallSite semantic_call_site(const char *file, int line) {
    auto origin = std::string(file) + ":" + std::to_string(line);
    return {origin, origin};
}
}

// A native-safe function pointer with no captured or managed owning payload.
#define LEMO_TEST_SEMANTIC_CALL_SITE() (+[]() -> lemo::util::CallSite { \
    return lemo::test::semantic_call_site(__FILE__, __LINE__); \
})
