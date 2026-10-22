#pragma once
#include <stdexcept>

namespace cspark {
class Cancelled : public std::runtime_error {
public:
    Cancelled() : std::runtime_error("query cancelled") {}
};

} // namespace cspark
