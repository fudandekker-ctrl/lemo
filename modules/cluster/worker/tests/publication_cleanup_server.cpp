#include "publication_cleanup_faults.hpp"
namespace lemo::worker_detail::publication_test {
ShuffleStagingReservation observe_staging(const std::string &key, ShuffleStagingReservation reservation) {
    if (faults && key == faults->key) {
        faults->staging = reservation.hold;
        faults->staging_bytes = reservation.bytes;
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
    stage_inputs(key, record, worker_detail::publication_test::observe_staging(key, reservation), context)
#include "../src/server.cpp"
#undef stage_inputs
#undef read_result_manifest
