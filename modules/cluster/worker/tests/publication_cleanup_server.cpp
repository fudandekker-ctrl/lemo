#include "publication_cleanup_faults.hpp"
#include "../src/shuffle_inputs.hpp"
namespace lemo::worker_detail::publication_test {
ShuffleStagingReservation observe_staging(const std::string &key, ShuffleStagingReservation reservation,
                                           const std::shared_ptr<ShuffleInputStore> &store) {
    if (faults && key == faults->key) {
        faults->staging = reservation.hold;
        faults->staging_bytes = reservation.bytes;
        if (faults->reserved.enabled) {
            faults->held_memory = store->used();
            faults->current_memory = [weak = std::weak_ptr<ShuffleInputStore>(store)] {
                auto live = weak.lock();
                return live ? live->used() : UINT64_MAX;
            };
            faults->reserved.pause();
        }
    } else if (faults && key == faults->peer_key) {
        faults->peer_memory = store->used();
        faults->peer_staging = reservation.bytes;
    } else if (faults && key == faults->retry_key) {
        faults->retry_staging = reservation.bytes;
    }
    return reservation;
}
ResultManifest read_manifest(const std::filesystem::path &path) {
    auto result=read_result_manifest(path);
    if(faults) {
        if(faults->matches(path))faults->candidate.pause();
    }
    return result;
}
}
// Compile the real server into this test executable, intercepting only the
// manifest read after candidate rename and the existing staging reservation.
// The static library's server object is
// not linked; this is not a reimplementation of admission/execution/maintenance.
#define read_result_manifest(...) worker_detail::publication_test::read_manifest(__VA_ARGS__)
#define stage_inputs(key, record, reservation, context) \
    stage_inputs(key, record, worker_detail::publication_test::observe_staging(key, reservation, shuffle_inputs), context)
#include "../src/server.cpp"
#undef stage_inputs
#undef read_result_manifest
