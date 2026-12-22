#pragma once
#include "lemo/query/write_execution.hpp"
#include "lemo/protocol/remote_task.hpp"
#include <stdexcept>

namespace lemo::master_detail {
inline std::string validate_result_locations(const TaskSpec &spec, const ResultManifest &result) {
    if (!(result.identity == spec.identity)) throw std::runtime_error("result identity/operation mismatch");
    const auto task_key = remote_task_key(spec.identity);
    for (const auto &file : result.outputs)
        if (file.path.parent_path() != "/objects" || file.path.filename().string() !=
            task_key + output_suffix(file.port,file.partition))
            throw std::runtime_error("unexpected artifact key");
    return task_key;
}
// The table observer can durably close an Attempt. Its input must be checked
// before that side effect, even though ordinary results are checked at confirm.
inline void observe_table_result(const TableAttemptObserver &observe, const RemoteTask &request,
    const SchedulingWorker &worker, const ResultManifest &result, int timeout,
    const CancellationContext &cancelled) {
    if (!observe || !request.spec.table_output) return;
    cancelled();
    validate_result_receipt(request.spec,result);
    validate_result_locations(request.spec,result);
    observe(request.spec,worker,&result,{},timeout,cancelled);
}
} // namespace lemo::master_detail
