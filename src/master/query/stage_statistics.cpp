#include "cspark/master/stage_statistics.hpp"
#include "cspark/master/materialization.hpp"
#include <algorithm>
#include <iomanip>
#include <limits>
#include <set>
#include <sstream>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("stage statistics: ") + message);
}
void add(uint64_t &total, uint64_t value) {
    require(value <= std::numeric_limits<uint64_t>::max() - total, "count overflow");
    total += value;
}

StageStatistics summarize_validated_stage(const ExecutionPlan &plan, const std::string &query_id,
    const std::string &plan_sha256, uint32_t stage_id, const std::vector<ResultManifest> &selected) {
    require(!query_id.empty(), "empty query");
    require(plan_sha256.size() == 64 && plan_sha256.find_first_not_of("0123456789abcdef") == std::string::npos,
        "invalid plan SHA256");
    const auto stage = std::find_if(plan.stages.begin(), plan.stages.end(),
        [&](const auto &s) { return s.id == stage_id; });
    require(stage != plan.stages.end(), "unknown stage");
    require(!is_table_output(*stage), "write table unsupported");
    require(selected.size() == stage->tasks.size(), "missing or excess selected tasks");
    StageStatistics result{query_id, plan_sha256, stage_id, {}, {}};
    std::set<uint32_t> tasks;
    std::set<std::filesystem::path> paths;
    for (const auto &manifest : selected) {
        const auto &identity = manifest.identity;
        require(identity.query_id == query_id && identity.stage_id == stage_id, "wrong identity");
        require(tasks.insert(identity.task_id).second, "duplicate task or mixed attempts");
        const auto task = std::find_if(stage->tasks.begin(), stage->tasks.end(),
            [&](const auto &t) { return t.id == identity.task_id; });
        require(task != stage->tasks.end(), "unknown task");
        require(manifest.operation == stage->operation, "wrong operation");
        validate_result_layout(plan_task_spec(plan,*stage,*task,identity,"/validate"),manifest);
        for (const auto &file : manifest.outputs) {
            require(!file.path.empty() && paths.insert(file.path.lexically_normal()).second, "duplicate or empty output path");
            auto &sum = result.port_partitions[{file.port,file.partition}];
            add(sum.rows, file.rows); add(sum.stored_bytes, file.bytes);
        }
        result.selected.push_back(identity);
    }
    for (const auto &entry : result.port_partitions) if (entry.first.first == 0) result.partitions.emplace(entry.first.second, entry.second);
    std::sort(result.selected.begin(), result.selected.end(),
        [](const auto &a, const auto &b) { return a.task_id < b.task_id; });
    return result;
}
} // namespace
StageStatistics MaterializationState::summarize_selected(uint32_t dataset,
    const std::vector<ResultManifest> &selected) const {
    return summarize_validated_stage(plan_, query_, digest_, dataset, selected);
}
StageStatistics summarize_stage(const ExecutionPlan &plan, const std::string &query_id,
    const std::string &plan_sha256, uint32_t stage_id, const std::vector<ResultManifest> &selected) {
    validate_plan(plan);
    return summarize_validated_stage(plan, query_id, plan_sha256, stage_id, selected);
}
std::map<uint32_t, StageStatistics> summarize_stages(const ExecutionPlan &plan, const std::string &query_id,
    const std::string &plan_sha256, const std::map<uint32_t, std::vector<ResultManifest>> &selected) {
    // One closed invocation: no reusable validation token or unchecked public path.
    // Every selected stage still receives the original identity/layout/overflow gates.
    validate_plan(plan);
    require(!query_id.empty(), "empty query");
    require(plan_sha256.size() == 64 && plan_sha256.find_first_not_of("0123456789abcdef") == std::string::npos,
        "invalid plan SHA256");
    std::map<uint32_t, StageStatistics> result;
    for (const auto &entry : selected)
        result.emplace(entry.first, summarize_validated_stage(plan, query_id, plan_sha256, entry.first, entry.second));
    return result;
}
std::string encode_stage_statistics(const StageStatistics &statistics) {
    // Port zero also has a legacy projection. Neither representation may hide
    // changed statistics when the encoder is used to compare AQE proofs.
    if (!statistics.port_partitions.empty()) {
        for(const auto &entry:statistics.partitions) {
            const auto found=statistics.port_partitions.find({0,entry.first});
            require(found!=statistics.port_partitions.end() && found->second.rows==entry.second.rows &&
                found->second.stored_bytes==entry.second.stored_bytes,"inconsistent port zero statistics");
        }
        for(const auto &entry:statistics.port_partitions)if(entry.first.first==0) {
            const auto found=statistics.partitions.find(entry.first.second);
            require(found!=statistics.partitions.end() && found->second.rows==entry.second.rows &&
                found->second.stored_bytes==entry.second.stored_bytes,"inconsistent legacy statistics");
        }
    }
    std::ostringstream out;
    out << "stage " << statistics.stage_id << " query " << std::quoted(statistics.query_id)
        << " plan_sha256 " << statistics.plan_sha256 << '\n';
    for (const auto &id : statistics.selected)
        out << "selected " << id.task_id << ' ' << id.attempt_id << '\n';
    for (const auto &partition : statistics.partitions)
        out << "partition " << partition.first << " rows " << partition.second.rows
            << " stored_bytes " << partition.second.stored_bytes << '\n';
    for (const auto &entry : statistics.port_partitions) if (entry.first.first != 0)
        out << "port " << entry.first.first << " partition " << entry.first.second << " rows " << entry.second.rows
            << " stored_bytes " << entry.second.stored_bytes << '\n';
    out << "end_stage\n";
    return out.str();
}
} // namespace cspark
