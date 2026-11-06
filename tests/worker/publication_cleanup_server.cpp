#include "publication_cleanup_faults.hpp"
namespace cspark::worker_detail::publication_test {
ResultManifest read_manifest(const std::filesystem::path &path) {
    auto result=read_result_manifest(path);
    if(faults) {
        if(faults->matches(path))faults->candidate.pause();
    }
    return result;
}
}
// Compile the real server into this test executable, intercepting only the
// manifest read after candidate rename. The static library's server object is
// not linked; this is not a reimplementation of admission/execution/maintenance.
#define read_result_manifest(...) worker_detail::publication_test::read_manifest(__VA_ARGS__)
#include "../../src/worker/server.cpp"
#undef read_result_manifest
