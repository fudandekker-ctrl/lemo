#pragma once
#include "cspark/common/result_batch.hpp"
#include "cspark/common/schema.hpp"

namespace cspark {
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
