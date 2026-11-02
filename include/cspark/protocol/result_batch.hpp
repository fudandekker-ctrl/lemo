#pragma once
#include "cspark/common/result_batch.hpp"
#include "cspark/common/schema.hpp"
#include <stdexcept>
#include <utility>

namespace cspark {
class ResultFetchError : public std::runtime_error {
public:
    std::string sqlstate;
    ResultFetchError(std::string state, const std::string &message)
        : std::runtime_error(message), sqlstate(std::move(state)) {}
};
struct ResultDescriptor {
    std::string token;
    Schema schema;
    ResultLimits limits;
};
} // namespace cspark
