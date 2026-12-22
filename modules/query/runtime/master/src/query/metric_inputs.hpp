#pragma once
#include "lemo/common/fingerprint.hpp"
#include "lemo/protocol/task.hpp"
#include <algorithm>
#include <filesystem>
#include <functional>
#include <optional>
#include <stdexcept>
#include <utility>
#include <vector>

namespace lemo::master_detail {
// The completion adapter consumes the local files synchronously. It must see
// every output, including empty buckets omitted from a compact selection.
template<class Download, class Prepare>
std::function<bool()> prepare_metric_inputs(const std::filesystem::path &job, const std::string &task_key,
        const ResultManifest &receipt, ResultManifest *full_candidate, Download download,
        const std::function<void()> &check_cancelled, Prepare prepare) {
    namespace fs = std::filesystem;
    const auto first = std::find_if(receipt.metrics.begin(), receipt.metrics.end(),
        [](const auto &metric) { return !metric.path.empty(); });
    if (first == receipt.metrics.end()) return prepare(receipt);
    const auto start = static_cast<size_t>(first - receipt.metrics.begin());

    // Reuse the selection's private copy until publication. Only sparse
    // compaction can leave us without an owned, complete manifest.
    std::optional<ResultManifest> expanded;
    auto &local = full_candidate ? *full_candidate : expanded.emplace(receipt);
    const auto root = job / "metric-input";
    const auto directory = root / task_key;
    struct Cleanup {
        const fs::path &root, &directory;
        std::vector<TaskMetricStateFile> &metrics;
        std::vector<fs::path> originals;
        bool created_root = false, created_directory = false;
        ~Cleanup() {
            std::error_code error;
            for (size_t i = 0; i < originals.size(); ++i) {
                if (originals[i].empty()) continue;
                metrics[i].path.swap(originals[i]);
                fs::remove(originals[i], error);
            }
            if (created_directory) fs::remove(directory, error);
            if (created_root) fs::remove(root, error);
        }
    } cleanup{root, directory, local.metrics, std::vector<fs::path>(local.metrics.size())};
    for (size_t i = start; i < local.metrics.size(); ++i) {
        auto &metric = local.metrics[i];
        if (metric.path.empty()) continue;
        const auto ordinal = std::to_string(i);
        const auto key = task_key + "-metric-" + ordinal;
        if (metric.path != fs::path("/objects") / key) throw std::logic_error("foreign Task metric object key");
        if (i == start) {
            cleanup.created_root = fs::create_directories(root);
            cleanup.created_directory = fs::create_directory(directory);
        }
        auto path = directory / (ordinal + ".parquet");
        download(key, metric.bytes, path);
        // RpcClient refuses existing destinations. Only a successful download
        // transfers ownership to this confirmation.
        cleanup.originals[i].swap(metric.path);
        metric.path.swap(path);
        const auto actual = fingerprint_local_file(metric.path, check_cancelled);
        if (actual.bytes != metric.bytes || actual.sha256 != metric.sha256)
            throw std::logic_error("Task metric state fingerprint differs");
    }
    return prepare(std::as_const(local));
}
} // namespace lemo::master_detail
