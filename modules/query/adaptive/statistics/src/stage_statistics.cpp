#include "lemo/adaptive/stage_statistics.hpp"
#include <algorithm>
#include <iomanip>
#include <limits>
#include <set>
#include <sstream>
#include <stdexcept>

namespace lemo {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("stage statistics: ") + message);
}
void add(uint64_t &total, uint64_t value) {
    require(value <= std::numeric_limits<uint64_t>::max() - total, "count overflow");
    total += value;
}

const ResultManifest &manifest_value(const ResultManifest &value) { return value; }
const ResultManifest &manifest_value(const std::shared_ptr<const ResultManifest> &value) { return *value; }
template <typename Selected>
StageStatistics summarize_validated_stage(const ExecutionPlan &plan, const std::string &query_id,
    const std::string &plan_sha256, uint32_t stage_id, const Selected &selected,
    const ExecutionPlanSnapshot *definition=nullptr, const MaterializedBlocks *compact=nullptr) {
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
    std::map<uint32_t,StageTaskBase> computations;
    std::map<uint32_t,const PlanTask *> task_index;
    std::map<uint32_t,uint32_t> empty_domains;
    if(!definition)for(const auto &task:stage->tasks)task_index.emplace(task.id,&task);
    for (const auto &entry : selected) {
        const auto &manifest = manifest_value(entry);
        const auto &identity = manifest.identity;
        require(identity.query_id == query_id && identity.stage_id == stage_id, "wrong identity");
        require(tasks.insert(identity.task_id).second, "duplicate task or mixed attempts");
        const auto found=task_index.find(identity.task_id);
        const auto task=definition?definition->find_task(stage_id,identity.task_id):
            (found==task_index.end()?nullptr:found->second);
        require(task!=nullptr, "unknown task");
        const auto layout = [&] {
            if (definition) return definition->task_base(stage_id, task->native_variant)->bind(*task, identity, "/validate");
            auto checked = computations.find(task->native_variant);
            if (checked == computations.end())
                checked = computations.emplace(task->native_variant, StageTaskBase(*stage, task->native_variant)).first;
            return checked->second.bind(*task, identity, "/validate");
        }();
        if (const auto *empty = compact ? compact->empty_buckets(identity.task_id) : nullptr) {
            empty->validate_layout(layout, manifest);
            for (const auto &port : empty->ports())
                empty_domains[port.first] = std::max(empty_domains[port.first], port.second.buckets);
        } else validate_result_layout(layout, manifest);
        for (const auto &file : manifest.outputs) {
            require(!file.path.empty() && paths.insert(file.path.lexically_normal()).second, "duplicate or empty output path");
            auto &sum = result.port_partitions[{file.port,file.partition}];
            add(sum.rows, file.rows); add(sum.stored_bytes, file.bytes);
        }
        result.selected.push_back(identity);
    }
    for (const auto &port : empty_domains)
        for (uint32_t bucket = 0; bucket < port.second; ++bucket)
            result.port_partitions.try_emplace({port.first, bucket});
    std::sort(result.selected.begin(), result.selected.end(),
        [](const auto &a, const auto &b) { return a.task_id < b.task_id; });
    return result;
}
} // namespace
StageStatistics MaterializationStatistics::summarize_selected(const ExecutionPlanSnapshot &definition,
    const std::string &query, const std::string &digest, uint32_t dataset, const MaterializedBlocks &selected) {
    return summarize_validated_stage(definition.plan(), query, digest, dataset, selected.producers, &definition, &selected);
}
StageStatistics summarize_materialized_stage(const ExecutionPlan &plan, const Materialization &materialization,
    const ValidatedAdaptivePlan *validated) {
    const auto &stats = materialization.statistics;
    if (validated) require(validated->matches(plan, stats.query_id), "statistics plan differs from validated snapshot");
    else validate_plan(plan);
    return summarize_validated_stage(plan, stats.query_id, stats.plan_sha256, stats.stage_id,
        materialization.blocks.producers, validated ? validated->snapshot().get() : nullptr, &materialization.blocks);
}
StageStatistics summarize_stage(const ExecutionPlan &plan, const std::string &query_id,
    const std::string &plan_sha256, uint32_t stage_id, const std::vector<ResultManifest> &selected, const ValidatedAdaptivePlan *validated) {
    if (validated) require(validated->matches(plan,query_id),"statistics plan differs from validated snapshot");
    else validate_plan(plan);
    return summarize_validated_stage(plan, query_id, plan_sha256, stage_id, selected,validated?validated->snapshot().get():nullptr);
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
    std::ostringstream out;
    out << "stage " << statistics.stage_id << " query " << std::quoted(statistics.query_id)
        << " plan_sha256 " << statistics.plan_sha256 << '\n';
    for (const auto &id : statistics.selected)
        out << "selected " << id.task_id << ' ' << id.attempt_id << '\n';
    for (const auto &entry : statistics.port_partitions) if (entry.first.first == 0)
        out << "partition " << entry.first.second << " rows " << entry.second.rows
            << " stored_bytes " << entry.second.stored_bytes << '\n';
    for (const auto &entry : statistics.port_partitions) if (entry.first.first != 0)
        out << "port " << entry.first.first << " partition " << entry.first.second << " rows " << entry.second.rows
            << " stored_bytes " << entry.second.stored_bytes << '\n';
    out << "end_stage\n";
    return out.str();
}
} // namespace lemo
