#include "lemo/common/log_record.hpp"
#include "lemo/protocol/log_context.hpp"
#include "lemo/master/stage_outputs.hpp"
#include <algorithm>
#include <stdexcept>

namespace lemo {
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::runtime_error(message);
}
bool same_task_order(const PlanStage &a, const PlanStage &b) {
    return &a == &b || std::equal(a.tasks.begin(), a.tasks.end(), b.tasks.begin(), b.tasks.end(),
        [](const PlanTask &left, const PlanTask &right) { return left.id == right.id; });
}
}
StageOutputTracker::StageOutputTracker(const ExecutionPlan &plan, std::string query, std::string digest,
    const std::filesystem::path &directory, std::string request_id, std::string master_session)
    : query_(std::move(query)), request_id_(std::move(request_id)), master_session_(std::move(master_session)), tracker_(plan, query_, std::move(digest)), shuffle_(plan),
      events_(directory / "materializations.log") {
    capture_log([&] {events_.append(LogRecord("master", "stage_outputs", "INFO", "materializations_opened")
        .field("message", "").context(context()).field("validity", "coordinator_execution_only"));});
}
StageOutputTracker::StageOutputTracker(std::shared_ptr<const ExecutionPlanSnapshot> plan,
    std::string query, std::string digest, const std::filesystem::path &directory, std::string request_id, std::string master_session)
    : query_(std::move(query)), request_id_(std::move(request_id)), master_session_(std::move(master_session)), tracker_(plan,query_,std::move(digest)), shuffle_(plan),
      events_(directory / "materializations.log") {
    capture_log([&] {events_.append(LogRecord("master", "stage_outputs", "INFO", "materializations_opened")
        .field("message", "").context(context()).field("validity", "coordinator_execution_only"));});
}
StageOutputTracker::~StageOutputTracker() {
    if(diagnostics_closed_)return;
    try {
        events_.append(LogRecord("master", "stage_outputs", "INFO", "materializations_closed")
            .field("message", "").context(context()));
    } catch (...) {} // Destruction cannot propagate diagnostic encoding errors.
}
void StageOutputTracker::retire_diagnostics(const std::filesystem::path &directory) noexcept {
    if(diagnostics_closed_)return;
    diagnostics_closed_=true;
    try {
        events_.append(LogRecord("master","stage_outputs","INFO","materializations_closed").context(context()));
        retire_log_files({events_},directory);
    } catch(...) {note_log_capture_failure();}
}
void StageOutputTracker::begin_job(std::shared_ptr<const ExecutionPlanSnapshot> next) {
    shuffle_.require_active();
    require(pending_.empty(), "SQL Job boundary has unconsumed selections");
    ShuffleManager layouts(next);
    tracker_.begin_job(std::move(next));
    shuffle_=std::move(layouts);
}
void StageOutputTracker::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, const ValidatedAdaptivePlan *validated) {
    shuffle_.require_active();
    // AQE changes the unstarted suffix, while retained producer registrations
    // and selected output facts keep their original owners and identities.
    if (validated) require(validated->matches(plan,query_),"Shuffle plan differs from validated revision");
    else validate_plan(plan);
    auto adoption=shuffle_.prepare_adoption(plan,stages);

    for (const auto &entry : pending_) require(std::find(stages.begin(), stages.end(), entry.second.local.identity.stage_id) == stages.end(),
        "adaptive stage has pending selections");

    tracker_.replace_unstarted_tasks(plan, stages, validated);

    shuffle_.adopt_plan(std::move(adoption));

}
void StageOutputTracker::selected(SelectedStageOutput output) {
    const auto key = remote_task_key(output.local.identity);
    require(output.local.identity.query_id == query_, "selected foreign query output");
    require(pending_.emplace(key, std::move(output)).second, "duplicate selected output");
}
void StageOutputTracker::replace_unstarted_graph(const ValidatedAdaptivePlan &proof,
    const std::vector<uint32_t> &revised) {
    shuffle_.require_active();
    require(proof.graph_replacement() && proof.snapshot() && proof.snapshot()->query() == query_,
        "source Shuffle graph differs from its query proof");
    auto adoption=shuffle_.prepare_adoption(proof.snapshot()->plan(),revised,proof.retired_stages());
    const std::set<uint32_t> changed(revised.begin(),revised.end());
    const std::set<uint32_t> retired(proof.retired_stages().begin(),proof.retired_stages().end());
    for (const auto &entry : pending_) require(!changed.count(entry.second.local.identity.stage_id) &&
        !retired.count(entry.second.local.identity.stage_id), "source graph has pending selections");
    tracker_.replace_unstarted_graph(proof,revised);
    shuffle_.adopt_plan(std::move(adoption));
}
void StageOutputTracker::register_selected(SelectedStageOutput output) {
    const auto identity = output.local.identity;
    require(identity.query_id == query_, "registered foreign query output");
    tracker_.register_selected(std::move(output));
}
void StageOutputTracker::collect(uint32_t stage, const std::vector<ResultManifest> &results) {
    for (const auto &manifest : results) {
        require(manifest.identity.query_id == query_ && manifest.identity.stage_id == stage,
            "Stage Attempt selected foreign output");
        const auto key = remote_task_key(manifest.identity);
        auto found = pending_.find(key);
        require(found != pending_.end(), "selected output missing");
        register_selected(std::move(found->second));
        pending_.erase(found);
    }
}
const SelectedStageOutput *StageOutputTracker::find(uint32_t stage, uint32_t task) const {
    return tracker_.selected(stage, task);
}
size_t StageOutputTracker::selected_count(const PlanStage &frozen) const {
    const auto &current = tracker_.stage_definition(frozen.id);
    // A retained Stage may live in another snapshot. Its dense indices must
    // still refer to the same ordered Task IDs before using the tracker count.
    require(same_task_order(current, frozen), "native Shuffle output domain differs from frozen Stage");
    return tracker_.selected_count(frozen.id);
}
std::vector<uint32_t> StageOutputTracker::missing(uint32_t id) const {
    return missing_tasks(id, nullptr).ids;
}
StageOutputTracker::MissingTasks StageOutputTracker::missing_tasks(uint32_t id, const PlanStage *requested) const {
    const auto &current = tracker_.stage_definition(id);
    const auto &tasks = current.tasks;
    const auto selected = tracker_.selected_count(id);
    require(selected <= tasks.size(), "selected Task count outside Stage domain");
    MissingTasks result{{}, !requested || selected == tasks.size() || same_task_order(current, *requested)};
    if (selected == tasks.size()) return result;
    result.ids.reserve(tasks.size() - selected);
    for (const auto &task : tasks)
        if (!selected || !find(id, task.id)) result.ids.push_back(task.id);
    return result;
}
void StageOutputTracker::commit(uint32_t id, uint64_t stage_round) {
    require(try_commit(id, stage_round), "incomplete Stage output");
}
bool StageOutputTracker::try_commit(uint32_t id, uint64_t stage_round) {
    const auto result = tracker_.try_complete(id);
    if (!result) return false;
    if (result->newly_ready && result->materialization) capture_log([&] {
        auto identity=context();identity.stage_id=id;if(stage_round)identity.stage_round=stage_round;
        LogRecord record("master", "stage_outputs", "INFO", "materialization_ready");
        const auto snapshot=tracker_.materialization_snapshot(id);
        record.field("message", "").context(identity)
            .field("generation", snapshot->generation).deferred_field("statistics",
                [snapshot]{return encode_stage_statistics(snapshot->statistics);},snapshot->retained_bytes);
        events_.append(std::move(record));
    });
    return true;
}

std::vector<TaskIdentity> StageOutputTracker::stage_identities(uint32_t stage) const {
    std::vector<TaskIdentity> result;
    for (const auto &task : tracker_.stage_definition(stage).tasks)
        if (const auto *selected = tracker_.selected(stage, task.id)) result.push_back(selected->local.identity);
    for (const auto &entry : pending_)
        if (entry.second.local.identity.stage_id == stage) result.push_back(entry.second.local.identity);
    return result;
}

bool StageOutputTracker::invalidate(const TaskIdentity &identity) {
    const auto key = remote_task_key(identity);
    const auto pending = pending_.find(key);
    LogContext log_context;
    capture_log([&] {
    log_context=task_log_context(identity,{request_id_,0,master_session_});
    const auto *selected=tracker_.selected(identity.stage_id,identity.task_id);
    if(!selected && pending!=pending_.end())selected=&pending->second;
    if(selected && selected->local.identity==identity) {
        log_context.worker=selected->worker.endpoint.str();log_context.incarnation=selected->worker.incarnation;
        log_context.registration=selected->worker.registration;log_context.worker_id=selected->worker.worker_id;
    }
    });
    bool changed = tracker_.invalidate(identity);
    if (pending != pending_.end()) { pending_.erase(pending); changed = true; }
    if (changed) capture_log([&] {
        events_.append(LogRecord("master", "stage_outputs", "INFO", "materialization_invalidated")
            .field("message", "").context(log_context));
    });
    return changed;
}
std::vector<SelectedStageOutput> StageOutputTracker::completed(uint32_t stage) const {
    return tracker_.stage_outputs(stage);
}
RemoteFile StageOutputTracker::input(const ProducerPartition &ref, std::string *sha256) const {
    const auto block = ShuffleBlockResolver(shuffle_, tracker_).block(ref);
    require(block.has_value(), "selected producer missing");
    if (sha256) *sha256 = block->sha256;
    return block->source;
}
std::vector<TaskIdentity> StageOutputTracker::on_worker(const SchedulingWorker &worker) const {
    std::vector<TaskIdentity> result;
    const auto matches = [&](const auto &selected) {
        return selected.worker.endpoint.str() == worker.endpoint.str() &&
            selected.worker.incarnation == worker.incarnation && selected.worker.registration == worker.registration;
    };
    for (const auto &identity : tracker_.outputs_on_worker(worker.endpoint, worker.incarnation))
        if (matches(*find(identity.stage_id, identity.task_id))) result.push_back(identity);
    for (const auto &entry : pending_)
        if (matches(entry.second)) result.push_back(entry.second.local.identity);
    return result;
}

std::optional<CachedPartitionRef> StageOutputTracker::cached_input(const RemoteTask &failed, uint32_t index) const {
    require(failed.spec.identity.query_id == query_, "foreign query input failure");
    require(index < failed.files.size(), "input failure missing remote source");
    const auto &stage = tracker_.stage_definition(failed.spec.identity.stage_id);
    const auto task = std::find_if(stage.tasks.begin(), stage.tasks.end(), [&](const auto &value) {
        return value.id == failed.spec.identity.task_id;
    });
    require(task != stage.tasks.end() && index < task->inputs.size(), "input failure missing task lineage");
    return task->inputs[index].cache;
}

std::optional<StageOutputTracker::InputLoss> StageOutputTracker::input_lost(const RemoteTask &failed, uint32_t index,
    const std::optional<ShuffleBlockIdentity> &shared) const {
    require(failed.spec.identity.query_id == query_, "foreign query input failure");
    require(index < failed.files.size(), "input failure missing remote source");
    const auto descriptor = std::find_if(failed.shuffle_reads.begin(),failed.shuffle_reads.end(),
        [&](const auto &read) {return read.input == index;});
    if (descriptor != failed.shuffle_reads.end()) {
        require(shared.has_value(),"shared FetchFailed lacks block identity");
        require(shared->snapshot == descriptor->snapshot && shared->producer.query_id == query_ &&
            shared->producer.stage_id == descriptor->stage && shared->port == descriptor->port &&
            shared->bucket >= descriptor->bucket_begin && shared->bucket < descriptor->bucket_end,
            "shared FetchFailed outside bound read");
        const auto &parent = tracker_.stage_definition(descriptor->stage);
        std::vector<uint32_t> maps;
        for (const auto &task : parent.tasks) maps.push_back(task.id);
        std::sort(maps.begin(),maps.end());
        const auto map = std::lower_bound(maps.begin(),maps.end(),shared->producer.task_id);
        require(map != maps.end() && *map == shared->producer.task_id &&
            size_t(map-maps.begin()) >= descriptor->map_begin && size_t(map-maps.begin()) < descriptor->map_end,
            "shared FetchFailed map outside bound domain");
        const auto selected = find(descriptor->stage,shared->producer.task_id);
        if (!selected) return InputLoss{descriptor->stage,{}};
        if (!(selected->local.identity == shared->producer) || selected->worker.incarnation != shared->incarnation) return {};
        if (selected->is_compact_empty(shared->port, shared->bucket)) return {};
        (void)selected->output_index(shared->port,shared->bucket);
        return InputLoss{descriptor->stage,selected->local.identity};
    }
    require(!shared,"concrete FetchFailed carries shared block identity");
    const auto &stage = tracker_.stage_definition(failed.spec.identity.stage_id);
    const auto task = std::find_if(stage.tasks.begin(), stage.tasks.end(), [&](const auto &task) {
        return task.id == failed.spec.identity.task_id;
    });
    require(task != stage.tasks.end(), "lineage task missing");
    require(index < task->inputs.size() && task->inputs[index].producer.has_value(),
        "external input unavailable; no producer lineage to recompute");
    const auto ref = *task->inputs[index].producer;
    const auto producer = find(ref.stage_id, ref.task_id);
    if (!producer) return InputLoss{ref.stage_id, {}};
    if (producer->is_compact_empty(ref.port, ref.partition)) return {};
    const auto &source = producer->sources.at(producer->output_index(ref.port, ref.partition));
    if (source.key != failed.files.at(index).key || source.owner.str() != failed.files.at(index).owner.str()) return {};
    return InputLoss{ref.stage_id, producer->local.identity};
}
} // namespace lemo
