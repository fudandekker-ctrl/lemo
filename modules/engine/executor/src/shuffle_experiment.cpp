#include "lemo/executor/detail/shuffle_experiment.hpp"
#include <stdexcept>

namespace lemo::executor_detail {
void validate_shuffle_experiment_trace(const std::string &mode, bool trace) {
    if (mode!="baseline" && !trace)
        throw std::invalid_argument("Shuffle Parquet experiment requires query trace");
}
}
