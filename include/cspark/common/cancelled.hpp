#pragma once
#include <stdexcept>

namespace cspark {
// Exception identity shared by planning and runtime. This header must remain
// standard-library-only; cancellation state and callbacks belong to cancellation.hpp.
class Cancelled : public std::runtime_error {
public:
    Cancelled() : std::runtime_error("query cancelled") {}
};
} // namespace cspark
