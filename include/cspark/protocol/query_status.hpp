#pragma once
#include <string>
namespace cspark {
struct QueryStatus {
    std::string id, state, phase, sqlstate, message;
};
} // namespace cspark
