#pragma once
#include "cspark/master/output_tracker.hpp"

namespace cspark::test {
inline SelectedTaskOutput selected_output(const ResultManifest &manifest) {
    SelectedTaskOutput value{manifest, {}, {{"127.0.0.1",9001},"worker-a","registration-a",2}, {}};
    for (const auto &file : manifest.outputs) {
        const auto key = remote_task_key(manifest.identity) + output_suffix(file.port,file.partition);
        value.sources.push_back({value.worker.endpoint,key,file.bytes,{},"",InputOrigin::ExchangeOutput});
        value.sha256.push_back(std::string(64,'b'));
    }
    return value;
}
inline void register_outputs(OutputTracker &tracker, const std::vector<ResultManifest> &manifests) {
    for (const auto &manifest : manifests) tracker.register_selected(selected_output(manifest));
}
} // namespace cspark::test
