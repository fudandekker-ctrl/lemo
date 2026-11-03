#pragma once

#include "shuffle_inputs.hpp"
#include <duckdb/common/file_system.hpp>

namespace cspark::worker_detail {
// Engine adapter consumed by fragment execution, outside the engine-free
// Shuffle storage/read-budget interface.
duckdb::unique_ptr<duckdb::FileSystem> shuffle_input_file_system(std::shared_ptr<ShuffleInputStore> store);
}
