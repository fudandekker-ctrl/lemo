#pragma once
#include <stdexcept>
#include <string>
#include <utility>

namespace lemo {
struct ClusterQueryError : std::runtime_error {
    std::string sqlstate;
    ClusterQueryError(std::string state, const std::string &message)
        : std::runtime_error(message), sqlstate(std::move(state)) {}
};
} // namespace lemo
