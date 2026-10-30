#include "cspark/worker/task_execution.hpp"
#include "task_computation.hpp"
#include <algorithm>
#include "cspark/protocol/task.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/storage/hdfs_bridge.hpp"
#include <cstdlib>
#include "cspark/executor/executor.hpp"
#include "cspark/common/schema.hpp"

#include <iostream>
#include <memory>
#include <stdexcept>

#ifdef CSPARK_TEST_LEGACY_TASKS
namespace cspark::worker_detail {
std::vector<OutputFile> execute_legacy_task(const TaskSpec &, DuckDBExecutor &,
    const std::vector<std::string> &, const std::filesystem::path &);
}
#endif

namespace cspark {
namespace fs = std::filesystem;
bool supports_input_pipeline(const TaskSpec &spec) {
    if (spec.operation != TaskOperation::LocalPlan || !spec.local_plan || spec.inputs.size() < 2 ||
        spec.input_ports.size() != 1 || spec.output_ports.size() != 1 || spec.table_output || spec.local_plan->inputs.size() != 1 ||
        spec.local_plan->outputs.size() != 1) return false;
    for (const auto &input : spec.inputs)
        if (!input.uri.empty() || input.empty || input.range) return false;
    return worker_detail::supports_input_pipeline(*spec.local_plan);
}
void execute_task(const TaskSpec &spec, DuckDBExecutor *provided_executor, const TaskInputPipeline &pipeline, PartitionWriteMode mode) {
    validate_task_spec(spec);
#ifndef CSPARK_TEST_LEGACY_TASKS
    if (spec.operation != TaskOperation::LocalPlan)
        throw std::invalid_argument("legacy SQL tasks are not supported by production Workers");
#endif
    if (pipeline && !supports_input_pipeline(spec)) throw std::invalid_argument("task does not support input pipeline");
    if (std::any_of(spec.inputs.begin(), spec.inputs.end(), [](const auto &input) { return input.range.has_value(); }) &&
        DuckDBExecutor::version() != "v2.0.0")
        throw std::runtime_error("Parquet range protocol requires DuckDB v2.0.0");
    for (const auto &input : spec.inputs) {
        if (input.uri.rfind("file://", 0) == 0 && !fs::is_regular_file(input.uri.substr(7)))
            throw std::runtime_error("shared local input missing: " + input.uri.substr(7));
        if (pipeline || !input.uri.empty() || input.empty) continue;
        if (!fs::is_regular_file(input.path) || fs::file_size(input.path) != input.bytes) {
            throw std::runtime_error("task input missing or resized: " + input.path.string());
        }
    }
    const auto &committed = spec.output_directory;
    const fs::path temporary = committed.string() + ".tmp";
    if (fs::exists(committed) || !fs::create_directory(temporary)) {
        throw std::runtime_error("task output already exists: " + task_name(spec.identity));
    }
    // Only remove the directory created by this invocation, after statement/result
    // handles and any owned connection/bridge have unwound. Never remove shared spill.
    struct IncompleteOutput {
        fs::path path;
        bool published = false;
        ~IncompleteOutput() {
            if (!published) {
                std::error_code ignored;
                fs::remove_all(path, ignored);
            }
        }
    } incomplete{temporary};
    ResultManifest manifest{spec.identity, spec.operation, {}, spec.table_output.has_value()};
    {
        auto owned = provided_executor ? nullptr : std::make_unique<DuckDBExecutor>((temporary / "spill").string());
        auto &executor = provided_executor ? *provided_executor : *owned;
        executor.check_stopped();
        std::shared_ptr<HdfsRangeBridge> hdfs;
        struct StopRegistration {
            DuckDBExecutor &executor;
            ~StopRegistration() { executor.set_stop_handler({}); }
        } stop_registration{executor};
        bool s3 = false, has_hdfs = false;
        for (const auto &input : spec.inputs) {
            s3 |= input.uri.rfind("s3://", 0) == 0;
            has_hdfs |= input.uri.rfind("hdfs://", 0) == 0;
        }
        if (s3) configure_s3(executor);
        else if (has_hdfs) configure_httpfs(executor);
        if (has_hdfs) {
            // This HTTP hop is a task-local bridge. Retrying its stopped socket
            // delays cancellation; distributed retries belong to the scheduler.
            executor.query("SET http_retries=0");
            const auto env = [](const char *name) {
                const auto value = std::getenv(name); return std::string(value ? value : "");
            };
            hdfs = std::make_shared<HdfsRangeBridge>(WebHdfsReader(
                env("CSPARK_HDFS_ENDPOINT"), env("CSPARK_HDFS_AUTHORITY"), env("CSPARK_HDFS_USER")),
                temporary / "hdfs-spill");
            executor.set_stop_handler([hdfs] { hdfs->request_stop(); });
        }
        std::vector<std::string> locations;
        for (const auto &input : spec.inputs) {
            locations.push_back(input.uri.rfind("hdfs://", 0) == 0 ? hdfs->location(input.uri) :
                (input.uri.rfind("file://", 0) == 0 ? input.uri.substr(7) :
                (input.uri.empty() ? input.path.string() : input.uri)));
        }
        if (spec.operation == TaskOperation::LocalPlan) {
            std::vector<LocalInputBinding> bindings;
            for (const auto &port : spec.input_ports) {
                LocalInputBinding binding; binding.port = port.port;
                for (auto index : port.inputs) {
                    if (spec.inputs[index].empty) binding.empty = true;
                    else {
                        binding.locations.push_back(locations[index]);
                        binding.ranges.push_back(spec.inputs[index].range);
                    }
                }
                bindings.push_back(std::move(binding));
            }
            if (spec.native_fragment)
                manifest.outputs = worker_detail::execute_native_fragment(*spec.native_fragment, bindings,
                    spec.output_ports.front(), executor, temporary, committed, spec.table_output, mode);
            else manifest.outputs = worker_detail::execute_fragment(*spec.local_plan, bindings, spec.output_ports,
                executor, temporary, committed, hdfs, pipeline, spec.table_output, mode);
        }
#ifdef CSPARK_TEST_LEGACY_TASKS
        else {
            manifest.outputs = worker_detail::execute_legacy_task(spec, executor, locations, temporary);
        }
#endif
        if (hdfs) {
            const auto stats = hdfs->stats();
            std::cout << task_name(spec.identity) << " hdfs status_requests=" << stats.status_requests
                << " range_requests=" << stats.range_requests << " failed_requests=" << stats.failed_requests
                << " status_ns=" << stats.status_ns << " range_ns=" << stats.range_ns
                << " range_bytes=" << stats.range_bytes << '\n';
        }
        executor.check_stopped();
    }
    if (provided_executor) provided_executor->check_stopped();
    validate_result_layout(spec, manifest);
    write_result_manifest(temporary / "manifest.txt", manifest);
    if (provided_executor) provided_executor->check_stopped();
    // Statement/result handles and any owned instance are closed. A caller-owned
    // connection can still be alive; WorkerServer arbitrates success vs cancellation.
    fs::rename(temporary, committed);
    incomplete.published = true;
    std::cout << task_name(spec.identity) << " committed manifest=" << (committed / "manifest.txt") << '\n';
}
} // namespace cspark
