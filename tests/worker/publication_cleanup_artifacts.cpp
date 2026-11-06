#include "publication_cleanup_faults.hpp"
namespace cspark::worker_detail::publication_test {
bool remove_inputs(const std::filesystem::path &path,std::shared_ptr<void> &lease,const LogContext &context) {
    if(faults) {
        if(faults->matches(path)) {
            faults->staging=lease;
            faults->inputs.pause();
            if(faults->fail_inputs)return false;
        }
    }
    return remove_staged_files(path,lease,context);
}
std::error_code remove_files(const std::filesystem::path &path) {
    if(faults) {
        if(faults->matches(path)) {
            ++faults->removals;
            faults->maintenance.pause();
            if(faults->fail_removal)return std::make_error_code(std::errc::permission_denied);
        }
    }
    return remove_private_files(path);
}
}
#define remove_staged_files(...) publication_test::remove_inputs(__VA_ARGS__)
#define remove_private_files(...) publication_test::remove_files(__VA_ARGS__)
#include "../../src/worker/artifact_lifecycle.cpp"
#undef remove_private_files
#undef remove_staged_files
