#pragma once
#include <string>
namespace lemo {
struct QueryStatus {
    std::string id, state, phase, sqlstate, message;
};
} // namespace lemo
