#include "publication_cleanup_faults.hpp"
namespace lemo::worker_detail::publication_test {
std::error_code remove_files(const std::filesystem::path &path) {
    if(faults) {
        if(faults->matches(path)) {
            // The first inputs deletion is the active task's unwind. The
            // maintenance owner can retry only after that execution exits.
            if (path.filename() == "inputs" && faults->initial_input_removal.exchange(false)) {
                faults->inputs.pause();
                if (faults->fail_inputs) return std::make_error_code(std::errc::permission_denied);
            } else {
                ++faults->removals;
                faults->maintenance.pause();
                if (faults->fail_removal) return std::make_error_code(std::errc::permission_denied);
            }
        }
    }
    return remove_private_files(path);
}
}
#define remove_private_files(...) publication_test::remove_files(__VA_ARGS__)
#include "../src/artifact_lifecycle.cpp"
#undef remove_private_files
