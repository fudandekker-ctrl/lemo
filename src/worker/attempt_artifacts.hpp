#pragma once
#include "cspark/worker/shuffle_io.hpp"

namespace cspark::worker_detail {
// Ordinary output/read ownership survives execution. The existing cleanup owner
// deletes files and releases staging quota; the runtime only requests cleanup.
struct AttemptArtifacts {
    bool cleanup_pending = false, cleanup_reported = false;
    uint32_t metadata_readers = 0;
    std::shared_ptr<void> staging_lease;
    std::optional<ResultManifest> result;
    std::vector<MaterializedShuffleBlock> output_blocks;
};

} // namespace cspark::worker_detail
