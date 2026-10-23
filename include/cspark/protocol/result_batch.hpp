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
// Error responses are separately bounded (4096 message bytes/16 KiB wire),
// independent of negotiated data-batch bytes. Never represents rows or EOF.
std::string encode_result_error(const ResultFetchError &error);
ResultFetchError decode_result_error(const std::string &wire);
std::string encode_result_pending(uint64_t sequence);
// False for a different response kind; pending frames must match this request.
bool decode_result_pending(const std::string &wire, uint64_t expected_sequence);
struct ResultDescriptor {
    std::string token;
    Schema schema;
    ResultLimits limits;
};
std::string encode_result_descriptor(const ResultDescriptor &descriptor);
ResultDescriptor decode_result_descriptor(const std::string &wire);
// Encoded payload, including framing, must fit the negotiated byte limit.
std::string encode_result_row(const ResultRow &row);
std::string encode_result_batch(const ResultBatch &batch, const ResultLimits &limits);
ResultBatch decode_result_batch(const std::string &wire, const ResultLimits &limits);
} // namespace cspark
