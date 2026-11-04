#pragma once
#include "cspark/worker/shuffle_io.hpp"

namespace cspark::worker_detail {
// Shared ordinary-artifact handle. Runtime may request cleanup; only the
// lifecycle owner mutates readers, publication metadata, quota and retry state.
class AttemptArtifacts {
public:
    void request_cleanup_locked() {cleanup_pending_=true;}
    bool cleanup_pending_locked() const {return cleanup_pending_;}
    bool has_readers_locked() const {return metadata_readers_!=0;}
    const std::optional<ResultManifest> &result_locked() const {return result_;}
private:
    friend class ArtifactLifecycle;
    bool cleanup_pending_=false,cleanup_reported_=false;
    uint32_t metadata_readers_=0;
    std::shared_ptr<void> staging_lease_;
    std::optional<ResultManifest> result_;
    std::vector<MaterializedShuffleBlock> output_blocks_;
};
} // namespace cspark::worker_detail
