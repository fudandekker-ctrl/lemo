#pragma once
#include "cspark/common/result_batch.hpp"

namespace cspark {
// Encoded payload, including framing, must fit the negotiated byte limit.
std::string encode_result_row(const ResultRow &row);
std::string encode_result_batch(const ResultBatch &batch, const ResultLimits &limits);
ResultBatch decode_result_batch(const std::string &wire, const ResultLimits &limits);
} // namespace cspark
