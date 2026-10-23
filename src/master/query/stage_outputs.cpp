#include "cspark/master/stage_outputs.hpp"
#include <algorithm>
#include <stdexcept>

namespace cspark {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::runtime_error(message);
}
}
StageOutputTracker::StageOutputTracker(const ExecutionPlan &plan, std::string query, std::string digest,
    const std::filesystem::path &directory)
    : plan_(plan), query_(std::move(query)), materializations_(plan, query_, std::move(digest)),
      events_(directory / "materializations.log") {
    require(bool(events_), "cannot open materialization events");
    events_ << "cspark_materializations 1\nvalidity coordinator_execution_only\n";
}
StageOutputTracker::~StageOutputTracker() { events_ << "closed\n"; }
const PlanStage &StageOutputTracker::definition(uint32_t id) const {
    const auto found = std::find_if(plan_.stages.begin(), plan_.stages.end(),
        [&](const auto &stage) { return stage.id == id; });
    require(found != plan_.stages.end(), "lineage stage missing");
    return *found;
}
void StageOutputTracker::selected(SelectedStageOutput output) {
    const auto key = remote_task_key(output.local.identity);
    require(output.local.identity.query_id == query_, "selected foreign query output");
    require(pending_.emplace(key, std::move(output)).second, "duplicate selected output");
}
void StageOutputTracker::restore(SelectedStageOutput output) {
    const auto identity = output.local.identity;
    require(identity.query_id == query_, "restored foreign query output");
    const auto &stage = definition(identity.stage_id);
    require(std::any_of(stage.tasks.begin(), stage.tasks.end(), [&](const auto &task) {
        return task.id == identity.task_id;
    }), "restored foreign task output");
    require(available_[identity.stage_id].emplace(identity.task_id, std::move(output)).second,
        "restored output replaced a valid selection");
}
void StageOutputTracker::collect(uint32_t stage, const std::vector<ResultManifest> &results) {
    for (const auto &manifest : results) {
        require(manifest.identity.query_id == query_ && manifest.identity.stage_id == stage,
            "Stage Attempt selected foreign output");
        const auto key = remote_task_key(manifest.identity);
        auto found = pending_.find(key);
        require(found != pending_.end(), "selected output missing");
        restore(std::move(found->second));
        pending_.erase(found);
    }
}
const SelectedStageOutput *StageOutputTracker::find(uint32_t stage, uint32_t task) const {
    const auto found = available_.find(stage);
    if (found == available_.end()) return nullptr;
    const auto output = found->second.find(task);
    return output == found->second.end() ? nullptr : &output->second;
}
std::vector<uint32_t> StageOutputTracker::missing(uint32_t id) const {
    std::vector<uint32_t> result;
    for (const auto &task : definition(id).tasks) if (!find(id, task.id)) result.push_back(task.id);
    return result;
}
void StageOutputTracker::commit(uint32_t id) {
    require(missing(id).empty(), "incomplete Stage output");
    std::vector<SelectedStageOutput> outputs;
    std::vector<ResultManifest> manifests;
    for (const auto &task : definition(id).tasks) {
        outputs.push_back(*find(id, task.id));
        manifests.push_back(outputs.back().local);
    }
    if (definition(id).operation != TaskOperation::WriteTable) {
        const auto &value = materializations_.commit(id, manifests);
        events_ << "ready " << id << " generation " << value.generation << '\n'
                << encode_stage_statistics(value.statistics);
        events_.flush();
        require(bool(events_), "cannot publish materialization event");
    }
    completed_[id] = std::move(outputs);
}
bool StageOutputTracker::invalidate(const TaskIdentity &identity) {
    const auto selected = find(identity.stage_id, identity.task_id);
    if (!selected || !(selected->local.identity == identity)) return false;
    if (materializations_.invalidate(identity)) {
        events_ << "invalidated " << identity.stage_id << ' ' << identity.task_id << ' ' << identity.attempt_id << '\n';
        events_.flush();
        require(bool(events_), "cannot invalidate materialization event");
    }
    available_.at(identity.stage_id).erase(identity.task_id);
    completed_.erase(identity.stage_id);
    return true;
}
const std::vector<SelectedStageOutput> &StageOutputTracker::completed(uint32_t stage) const {
    return completed_.at(stage);
}
RemoteFile StageOutputTracker::input(const ProducerPartition &ref) const {
    require(materializations_.ready(ref.stage_id), "parent dataset is not materialized");
    const auto producer = find(ref.stage_id, ref.task_id);
    require(producer != nullptr, "selected producer missing");
    const auto &files = producer->local.outputs;
    const auto file = std::find_if(files.begin(), files.end(), [&](const auto &output) {
        return output.partition == ref.partition && output.port == ref.port;
    });
    require(file != files.end(), "selected partition missing");
    return producer->sources.at(static_cast<size_t>(file - files.begin()));
}
std::optional<StageOutputTracker::InputLoss> StageOutputTracker::input_lost(const RemoteTask &failed, uint32_t index) const {
    const auto &stage = definition(failed.spec.identity.stage_id);
    const auto task = std::find_if(stage.tasks.begin(), stage.tasks.end(), [&](const auto &task) {
        return task.id == failed.spec.identity.task_id;
    });
    require(task != stage.tasks.end(), "lineage task missing");
    require(index < task->inputs.size() && task->inputs[index].producer.has_value(),
        "external input unavailable; no producer lineage to recompute");
    const auto ref = *task->inputs[index].producer;
    const auto producer = find(ref.stage_id, ref.task_id);
    if (!producer) return InputLoss{ref.stage_id, {}};
    const auto &files = producer->local.outputs;
    const auto file = std::find_if(files.begin(), files.end(), [&](const auto &output) {
        return output.partition == ref.partition && output.port == ref.port;
    });
    require(file != files.end(), "lineage partition missing");
    if (producer->sources.at(static_cast<size_t>(file - files.begin())).key != failed.files.at(index).key) return {};
    return InputLoss{ref.stage_id, producer->local.identity};
}
} // namespace cspark
