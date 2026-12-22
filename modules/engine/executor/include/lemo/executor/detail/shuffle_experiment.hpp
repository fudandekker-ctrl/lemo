#pragma once
#include <string>

namespace lemo::executor_detail {
// Kept in its own archive member so the timing fixture can supply a stricter
// two-mode contract without recompiling or changing the Parquet writer.
void validate_shuffle_experiment_trace(const std::string &mode, bool trace);
}
