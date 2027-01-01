#include "lemo/common/startup_trace.hpp"
#include "lemo/master/native_job.hpp"
#include "lemo/query/detail/native_metric_targets.hpp"
#include "lemo/adaptive/validated_plan.hpp"
#include "lemo/master/stage_outputs.hpp"
#include "lemo/scheduler/active_job.hpp"
#include "lemo/scheduler/result_stage.hpp"
#include "lemo/scheduler/shuffle_map_stage.hpp"
#include "lemo/plan/comparison.hpp"
#include <algorithm>
#include <chrono>
#include <limits>
#include <numeric>
#include <set>
#include <stdexcept>

namespace lemo {
namespace {
namespace s = scheduler;
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
// Inspect the current selection after final-result recovery. A TaskSet round
// may contain only the missing maps, and its round is not a generation.
void trace_single_hash_output(const ExecutionPlan &plan, const NativeJobCompilation &job,
                              const StageOutputTracker &outputs) noexcept {
    const PlanStage *producer = nullptr;
    for (const auto &stage : plan.stages) {
        if (stage.exchanges.empty()) continue;
        if (producer || stage.exchanges.size() != 1 || stage.exchanges.front().kind != ExchangeKind::Hash) return;
        producer = &stage;
    }
    if (!producer) return;
    log_planning_decision("stage_outputs", "selected_hash_exchange", [&](LogRecord &record) {
        const auto &exchange = producer->exchanges.front();
        LogContext context;
        context.query_id = outputs.query();
        context.stage_id = producer->id;
        record.context(context).field("exchange_id", uint64_t(exchange.id))
            .field("output_port", uint64_t(exchange.port)).field("buckets", uint64_t(exchange.buckets));
        const NativeCompiledStage *owner = nullptr;
        for (const auto &stage : job.stages) {
            if (stage.execution_stage != producer->id || stage.exchange != exchange.id ||
                    stage.output_port != exchange.port || !stage.shuffle_id) continue;
            if (owner) {
                record.field("reason", "ambiguous-owner");
                return;
            }
            owner = &stage;
        }
        if (!owner) {
            record.field("reason", "missing-owner");
            return;
        }
        record.field("shuffle_id", int64_t(*owner->shuffle_id));
        const auto current = outputs.statistics({producer->id, exchange.port});
        if (!current) {
            record.field("reason", "unavailable");
            return;
        }
        record.field("generation", current->generation).field("selected_maps", uint64_t(current->selected_tasks));
        if (current->selected_tasks && current->partitions != exchange.buckets) {
            record.field("reason", "incomplete");
            return;
        }
        const auto &summary = current->summary;
        if (summary.rows) record.field("rows", *summary.rows);
        if (summary.stored_bytes) record.field("stored_bytes", *summary.stored_bytes);
        record.field("reason", summary.rows && summary.stored_bytes ? "selected" : "overflow");
    });
}
int32_t count(size_t value) {
    require(value <= size_t(std::numeric_limits<int32_t>::max()), "native Job exceeds source Int domain");
    return static_cast<int32_t>(value);
}
const PlanStage &stage_definition(const ExecutionPlanSnapshot &snapshot, uint32_t id,
        size_t position = std::numeric_limits<size_t>::max()) {
    const auto &stages = snapshot.plan().stages;
    // A read revision keeps its source index but may reorder the plan.
    if (position < stages.size() && stages[position].id == id) return stages[position];
    const auto found = std::find_if(stages.begin(), stages.end(), [&](const auto &stage) { return stage.id == id; });
    require(found != stages.end(), "native Job execution Stage missing");
    return *found;
}
// Retain the actual validated PlanTasks, including complete input ranges. The
// optional partition_id is provenance only; it never certifies read coverage.
class Domain final : public s::NativeStageDomain {
public:
    Domain(std::shared_ptr<const ExecutionPlanSnapshot> snapshot, const PlanStage &planned)
        : snapshot_(std::move(snapshot)), planned_(planned) {
        require(bool(snapshot_), "native Stage domain missing snapshot");
        validate_query();
        // Verify the complete read binding once against the retained immutable
        // snapshot. NativeStageInput checks uniqueness of the projected IDs.
        partitions_.reserve(planned_.tasks.size());
        for (const auto &task : planned_.tasks) {
            const auto *certified = snapshot_->find_task(planned_.id, task.id);
            require(certified && plan_comparison_detail::Comparison::same(*certified, task),
                "native Stage Task binding changed");
            partitions_.push_back({task.id, task.partition_id});
        }
    }
    void validate_binding() const override {
        validate_query();
        require(planned_.tasks.size() == partitions_.size(), "native Stage domain changed");
    }
    const std::vector<s::NativeExecutionPartition> &partitions() const override { return partitions_; }
    const PlanStage &planned() const { return planned_; }
    void matches(const ExecutionPlanSnapshot &snapshot) const {
        validate_binding();
        if (&snapshot == snapshot_.get()) return;
        require(snapshot.query() == snapshot_->query() &&
            plan_comparison_detail::Comparison::same(stage_definition(snapshot, planned_.id), planned_),
            "native Stage frozen domain differs from current snapshot");
    }
private:
    void validate_query() const {
        require(!snapshot_->query().empty(), "native Stage domain missing query");
    }
    const std::shared_ptr<const ExecutionPlanSnapshot> snapshot_;
    const PlanStage &planned_; // Borrowed from the retained snapshot.
    std::vector<s::NativeExecutionPartition> partitions_;
};
class Availability final : public s::NativeStageOutputAvailability {
public:
    Availability(std::shared_ptr<StageOutputTracker> outputs, std::shared_ptr<const Domain> domain)
        : outputs_(std::move(outputs)), domain_(std::move(domain)) {}
    void require_active() const override {
        outputs_->require_active();
        domain_->validate_binding();
    }
    int32_t num_available_outputs() const override {
        return count(outputs_->selected_count(domain_->planned()));
    }
    std::optional<std::vector<int32_t>> find_missing_partitions() const override {
        const auto &parts = domain_->partitions();
        const auto available = outputs_->selected_count(domain_->planned());
        require(available <= parts.size(), "native Shuffle output count outside frozen domain");
        const auto missing = parts.size() - available;
        std::vector<int32_t> result;
        if (!missing) return result;
        result.reserve(missing);
        const auto stage = domain_->planned().id;
        for (size_t i = 0; i < parts.size(); ++i)
            if (!available || !outputs_->find(stage, parts[i].task_id)) result.push_back(count(i));
        require(result.size() == missing, "native Shuffle missing Task outside frozen domain");
        return result;
    }
private:
    std::shared_ptr<StageOutputTracker> outputs_;
    std::shared_ptr<const Domain> domain_;
};
struct BroadcastBuildReceipt {
    uint32_t output_id;
    std::shared_ptr<const ResultManifest> selected;
};
class BroadcastBuildListener final : public s::JobListener {
public:
    BroadcastBuildListener(AsyncLogFile log,std::string query):log_(std::move(log)),query_(std::move(query)) {}
    void task_succeeded(int32_t index,const std::any &value) override {
        const auto &receipt=std::any_cast<const BroadcastBuildReceipt &>(value);
        require(receipt.output_id==uint32_t(index) && receipt.selected && receipt.selected->identity.query_id==query_,
            "native broadcast collection receipt mismatch");
        log_.append(LogRecord("master","native_job","INFO","native_broadcast_build_selected")
            .field("query",query_).field("output",index));
    }
    void job_failed(std::exception_ptr) override {
        log_.append(LogRecord("master","native_job","INFO","native_broadcast_job_failed").field("query",query_));
    }
private:
    AsyncLogFile log_;
    std::string query_;
};
class LoggingListener final : public s::JobListener {
public:
    LoggingListener(AsyncLogFile log, std::string query) : log_(std::move(log)), query_(std::move(query)) {}
    void task_succeeded(int32_t index, const std::any &result) override {
        if (result.type() == typeid(std::shared_ptr<const Materialization>)) {
            const auto &source = std::any_cast<const std::shared_ptr<const Materialization> &>(result);
            require(index == 0 && source && source->generation && source->statistics.query_id == query_,
                "native Exchange Job listener receipt mismatch");
            log_.append(LogRecord("master", "native_job", "INFO", "native_exchange_prepared")
                .field("query_id", query_).field("stage", source->statistics.stage_id)
                .field("generation", source->generation));
            return;
        }
        if (result.type() == typeid(NativeTablePartitionReceipt)) {
            const auto &receipt = std::any_cast<const NativeTablePartitionReceipt &>(result);
            require(receipt.selected && receipt.selected->table_output && receipt.definition && receipt.stage_round &&
                receipt.definition->query() == query_ && receipt.output_id == uint32_t(index),
                "native table Job listener receipt mismatch");
            log_.append(LogRecord("master", "native_job", "INFO", "native_table_partition_handed_off")
                .field("query_id",query_).field("output_id",uint64_t(index))
                .field("task_id",uint64_t(receipt.selected->identity.task_id))
                .field("attempt_id",uint64_t(receipt.selected->identity.attempt_id))
                .field("stage_round",receipt.stage_round).field("definition_sha256",receipt.definition->sha256()));
            return;
        }
        const auto &receipt = std::any_cast<const NativeResultPartitionReceipt &>(result);
        require(receipt.selected && receipt.definition && receipt.stage_round &&
            receipt.definition->query() == query_ && receipt.output_id == uint32_t(index),
            "native Job listener receipt mismatch");
        log_.append(LogRecord("master", "native_job", "INFO", "native_job_task_succeeded")
            .field("query_id", query_).field("output_id", uint64_t(index))
            .field("task_id", uint64_t(receipt.selected->identity.task_id))
            .field("attempt_id", uint64_t(receipt.selected->identity.attempt_id))
            .field("stage_round", receipt.stage_round)
            .field("definition_sha256", receipt.definition->sha256())
            .field("publication_sha256", receipt.publication.sha256));
    }
    void job_failed(std::exception_ptr error) override {
        require(bool(error), "native Job listener missing failure");
        log_.append(LogRecord("master", "native_job", "ERROR", "native_job_failed").field("query_id", query_));
    }
private:
    AsyncLogFile log_;
    std::string query_;
};
int64_t now_ms() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
}

// Publish the role lookup and the compilation that owns its Stage witnesses
// together. A result worker can finish on the previous graph during a replan.
struct NativeJobExecution::StageIndex {
    enum class Role { Map, Result, Ambiguous };
    struct Group {
        size_t position = 0;
        Role role = Role::Ambiguous;
        bool preparation = false;
        std::vector<const NativeCompiledStage *> sources;
    };
    StageIndex(std::shared_ptr<const NativeJobCompilation> compilation, const ExecutionPlan &plan)
        : job(std::move(compilation)) {
        for (size_t i = 0; i < plan.stages.size(); ++i) groups[plan.stages[i].id].position = i;
        for (auto id : job->preparation_stages) {
            auto it = groups.find(id);
            require(it != groups.end() && !it->second.preparation, "native Exchange action has a foreign or repeated producer");
            it->second.preparation = true;
        }
    }
    bool is_result(const NativeCompiledStage &stage) const {
        return stage.broadcast || stage.id == job->result_stage;
    }
    bool add(const NativeCompiledStage &stage) {
        require(std::holds_alternative<s::FragmentOrigin>(stage.provenance->origin) == bool(job->fragment),
            "native Job source kind differs from its binding");
        if (!definitions.emplace(stage.id, &stage).second) return false;
        const auto kind = is_result(stage) ? Role::Result : Role::Map;
        auto it = groups.find(stage.execution_stage);
        require(it != groups.end(), "native Job execution Stage missing");
        auto &group = it->second;
        if (group.sources.empty()) group.role = kind;
        else if (group.role != kind) group.role = Role::Ambiguous;
        group.sources.push_back(&stage);
        return true;
    }
    Role role(uint32_t execution_stage) const {
        const auto found = groups.find(execution_stage);
        return found == groups.end() ? Role::Ambiguous : found->second.role;
    }
    bool validate_metrics(const ExecutionPlanSnapshot &snapshot,
            const NativeJobCompilation::MetricsPreparation &prepare, const char *error) const {
        bool has_metrics = false;
        for (const auto &stage : snapshot.plan().stages) {
            if (!native_job_detail::stage_has_metrics(snapshot, stage)) continue;
            require(prepare && role(stage.id) != Role::Ambiguous, error);
            has_metrics = true;
        }
        return has_metrics;
    }

    std::shared_ptr<const NativeJobCompilation> job;
    std::map<int32_t, const NativeCompiledStage *> definitions;
    std::map<uint32_t, Group> groups;
};

struct NativeJobExecution::Impl {
    std::shared_ptr<const StageIndex> index;
    NativeJobCompilation::MetricsPreparation prepare_metrics;
    std::shared_ptr<const ExecutionPlanSnapshot> initial;
    std::shared_ptr<const ExecutionPlanSnapshot> installed;
    std::set<int32_t> retired_stage_ids;
    std::shared_ptr<StageOutputTracker> outputs;
    AsyncLogFile log;
    std::map<int32_t, s::Stage::Ptr> stages;
    // Sources sharing an execution Stage have one frozen Task domain.
    // Their Stage objects, provenance and observed rounds remain independent.
    std::map<uint32_t, std::shared_ptr<const Domain>> domains;
    struct Registration {
        explicit Registration(const s::ActiveJob::Ptr &value) : job(value) {}
        s::ActiveJob::Ptr job;
        // job owns the final Stage and its immutable chain of parents.
        std::vector<s::Stage *> members;
    };
    std::map<int32_t, Registration> jobs;
    s::ActiveJob::Ptr result_job;
    using JobsByStage = std::map<int32_t, s::ActiveJob::Ptr>;
    JobsByStage broadcast_jobs;
    JobsByStage preparation_jobs;
    int32_t next_broadcast_job_id = 1;
    std::shared_ptr<const Materialization> prepared;
    std::shared_ptr<const ExecutionPlanSnapshot> prepared_definition;
    MaterializedBlocks::Producers prepared_results;
    std::exception_ptr action_error, incomplete_action_error;
    std::shared_ptr<NativeResultActionObserver> result_observer;
    bool action_notified = false;
    bool closed = false, publication = false;

    MaterializedBlocks::Producers ordered_selection(uint32_t stage, const Materialization &materialization) const;
    const NativeCompiledStage &result_for_preparation(
        const std::shared_ptr<const ExecutionPlanSnapshot> &, NativeJobCompilation::Action) const;

    uint64_t completed_result_round(const char *error) const {
        const auto &stage = result_job->final_stage;
        require(stage->native_round() && stage->latest_info()->completion_time &&
            !stage->latest_info()->failure_reason, error);
        return *stage->native_round();
    }

    void event(const char *name) noexcept {
        capture_log([&] {log.append(LogRecord("master", "native_job", "INFO", name)
            .field("query_id", initial->query()));});
    }
    void action_failed(std::exception_ptr error) noexcept {
        if (!action_error) action_error = error;
        event("native_job_action_failed");
        if (index->job->action_failed) {
            try { index->job->action_failed(error); }
            catch (...) { event("native_job_action_failure_observer_failed"); }
        }
    }
    void finish_action(std::optional<NativeResultActionPublication> receipt, std::exception_ptr error) noexcept {
        if (action_notified || !result_observer) return;
        // Delivery bookkeeping only: Job, DAG, selected Attempts and result
        // publication have already been decided by their original owners.
        action_notified = true;
        const auto observer = result_observer; // Remains alive across a reentrant close.
        try { observer->finished(std::move(receipt), error); }
        catch (...) { action_failed(std::current_exception()); }
    }
    s::Stage::Ptr ensure_stage(int32_t id, const std::shared_ptr<const ExecutionPlanSnapshot> &snapshot,
        const PlanStage &planned, std::set<int32_t> &visiting) {
        const auto existing = stages.find(id);
        if (existing != stages.end()) {
            domains.at(index->definitions.at(id)->execution_stage)->matches(*snapshot);
            return existing->second;
        }
        const auto found = index->definitions.find(id);
        require(found != index->definitions.end() && visiting.insert(id).second, "native Stage parent missing or cyclic");
        const auto &definition = *found->second;
        require(definition.execution_stage == planned.id, "native Stage parent must begin before its consumer");
        std::vector<s::Stage::Ptr> parents;
        for (auto parent : definition.parents) parents.push_back(ensure_stage(parent, snapshot, planned, visiting));
        const auto prior = domains.find(planned.id);
        if (prior != domains.end()) prior->second->matches(*snapshot);
        const auto domain = prior == domains.end() ? std::make_shared<const Domain>(snapshot, planned) : prior->second;
        auto input = std::make_shared<s::NativeStageInput>(*definition.provenance, domain);
        s::Stage::Ptr stage;
        if (index->is_result(definition)) {
            if(definition.broadcast) {
                require((id!=index->job->result_stage || index->job->action==NativeJobCompilation::Action::ExchangePreparation) &&
                    definition.exchange && !definition.shuffle_id,
                    "native broadcast ResultStage has a result/Shuffle role collision");
                const auto exchange=std::find_if(planned.exchanges.begin(),planned.exchanges.end(),[&](const auto &entry) {
                    return entry.id==*definition.exchange && entry.port==definition.output_port;
                });
                require(exchange!=planned.exchanges.end() && exchange->kind==ExchangeKind::Broadcast && exchange->buckets==1,
                    "native build ResultStage lost its actual Broadcast Exchange");
            }
            std::vector<int32_t> partitions(domain->partitions().size());
            std::iota(partitions.begin(), partitions.end(), 0);
            stage = std::make_shared<s::ResultStage>(id, input, std::move(partitions), std::move(parents),
                definition.broadcast ? next_broadcast_job_id : 0);
        } else {
            require(definition.exchange && definition.shuffle_id, "native map Stage missing actual Shuffle mapping");
            const auto exchange = std::find_if(planned.exchanges.begin(), planned.exchanges.end(),
                [&](const auto &entry) { return entry.id == *definition.exchange && entry.port == definition.output_port; });
            require(exchange != planned.exchanges.end(), "native source Shuffle differs from execution Exchange/port");
            stage = std::make_shared<s::ShuffleMapStage>(id, input, std::move(parents), 0,
                *definition.shuffle_id, std::make_shared<Availability>(outputs, domain));
        }
        if (prior == domains.end()) domains.emplace(planned.id, domain);
        stages.emplace(id, stage);
        visiting.erase(id);
        return stage;
    }
    void register_job(const s::ActiveJob::Ptr &job, JobsByStage *by_stage = nullptr) {
        const auto [entry, inserted] = jobs.try_emplace(job->job_id, job);
        require(inserted, "native Job already registered");
        auto &members = entry->second.members;
        try {
            // Spark updateJobIdStageIdMaps: visit each original Stage once per Job.
            // Record it before mutating job_ids so rollback never needs to allocate.
            const auto add = [&](s::Stage *stage) {
                members.push_back(stage);
                if (!stage->job_ids.insert(job->job_id).second) members.pop_back();
            };
            add(job->final_stage.get());
            for (size_t i = 0; i < members.size(); ++i)
                for (const auto &parent : members[i]->parents) add(parent.get());
            if (auto result = std::dynamic_pointer_cast<s::ResultStage>(job->final_stage)) result->set_active_job(job);
            else if (auto map = std::dynamic_pointer_cast<s::ShuffleMapStage>(job->final_stage)) map->add_active_job(job);
            else throw std::logic_error("native Job has an unsupported final Stage");
            if (by_stage) require(by_stage->emplace(job->final_stage->id, job).second,
                "native Stage already has a registered Job");
        } catch (...) {
            unlink(job);
            throw;
        }
    }
    void unlink(const s::ActiveJob::Ptr &job) noexcept {
        const auto entry = jobs.find(job->job_id);
        if (entry == jobs.end() || entry->second.job != job) return;
        for (auto *stage : entry->second.members) stage->job_ids.erase(job->job_id);
        if (auto result = std::dynamic_pointer_cast<s::ResultStage>(job->final_stage)) result->remove_active_job();
        else if (auto map = std::dynamic_pointer_cast<s::ShuffleMapStage>(job->final_stage)) map->remove_active_job(job);
        jobs.erase(entry);
    }

    // The coordinator has already published the result or handed off the table
    // selection. Fence reentry before notifying any listener, including on error.
    template <class MakeReceipt>
    void complete_partitions(const char *event_name, MakeReceipt make_receipt) noexcept {
        publication = true;
        const auto job = result_job;
        auto results = std::move(prepared_results);
        const auto finish_job = [&] {
            unlink(job);
            event(event_name);
        };
        if (results.empty()) finish_job();
        for (size_t i = 0; i < results.size(); ++i) {
            // Spark ResultTask marks outputId, then cleans up before the last callback.
            job->finished[i] = true;
            if (++job->num_finished == job->num_partitions) finish_job();
            try {
                job->listener->task_succeeded(count(i), make_receipt(uint32_t(i), results[i]));
            } catch (...) {
                auto error = std::current_exception();
                action_failed(error);
                try { job->listener->job_failed(error); }
                catch (...) { action_failed(std::current_exception()); }
            }
        }
    }
};

// The immutable validation proof covers all task inputs, ranges, schema,
// snapshot and expressions. Recheck the mapping to this Job before any
// registration, factory invocation or Task submission.
static void validate_fragment_job(const NativeJobCompilation &job, const ExecutionPlanSnapshot &snapshot) {
    const auto &binding = *job.fragment;
    const auto &plan = snapshot.plan();
    const size_t count = binding.writers.size() + 1;
    require(job.action == NativeJobCompilation::Action::Result && !job.source_plan_selected &&
        job.definition == binding.definition && !job.definition.owner_before(binding.definition) &&
        !binding.definition.owner_before(job.definition) && job.properties && job.stages.size() == count &&
        job.make_metrics_completion && job.make_result_observer &&
        !plan.snapshots.empty() && plan.snapshots.size() <= 2, "fragment Job requires its original single Result binding");
    // Each writer and the Result have one bound output. Check the bijection before
    // resolving parent IDs, which need not match EP IDs or vector positions.
    std::set<int32_t> ids, shuffles;
    std::set<uint32_t> executions;
    for (const auto &source : job.stages) {
        require(ids.insert(source.id).second && executions.insert(source.execution_stage).second,
            "fragment Job repeated a stage");
        const auto &stage = stage_definition(snapshot, source.execution_stage);
        auto expected = binding.provenance;
        if (source.id == job.result_stage) {
            require(stage.id == plan.result_stage && source.output_port == plan.result_port,
                "fragment Job changed source or target");
            require(!source.broadcast && !source.exchange && !source.shuffle_id && stage.exchanges.empty(),
                "fragment Job changed its Result");
        } else {
            const auto it = binding.writers.find({stage.id, source.output_port});
            require(it != binding.writers.end() && stage.exchanges.size() == 1,
                "fragment Job changed its writer set");
            expected = it->second;
            const auto &edge = stage.exchanges.front();
            require(source.exchange == edge.id && source.output_port == edge.port,
                "fragment Job changed its Exchange producer");
            if (source.broadcast) {
                require(!source.shuffle_id && source.parents.empty() && edge.kind == ExchangeKind::Broadcast &&
                    edge.buckets == 1, "fragment Job changed its broadcast collection");
            } else {
                require(source.shuffle_id && *source.shuffle_id >= 0 && shuffles.insert(*source.shuffle_id).second &&
                    edge.kind == ExchangeKind::Hash, "fragment Job changed its Hash producer");
            }
        }
        require(expected && source.provenance == expected && !source.provenance.owner_before(expected) &&
            !expected.owner_before(source.provenance) && stage.native_fragment && stage.native_variants.empty(),
            "fragment Job changed source or target");
        const auto *origin = std::get_if<s::FragmentOrigin>(&expected->origin);
        require(origin && origin->execution_stage == stage.id && origin->output_port == source.output_port &&
            origin->shuffle_id == source.shuffle_id && origin->broadcast == source.broadcast,
            "fragment Job changed its source identity");
    }
    // Stop at the first Exchange on each path. Two ports may read the
    // same output, but the compiled parent list must still be a set.
    std::set<uint32_t> narrow;
    for (const auto &source : job.stages) {
        const auto &stage = stage_definition(snapshot, source.execution_stage);
        if (stage.tasks.empty()) {
            require(source.id == job.result_stage && source.parents.empty() && count == 1 &&
                !binding.coalesce_result && stage.native_fragment->sources.empty() &&
                stage.native_fragment->partitioning.scope == NativePartitionScope::RowLocal,
                "empty fragment Job must have one source-free Result");
            continue;
        }
        const auto &reader = stage.tasks.front();
        std::set<std::pair<uint32_t, uint32_t>> remaining;
        for (const auto &port : reader.input_ports) {
            if (port.kind == PartitionReadKind::Source) continue;
            const auto *read = &reader.inputs.at(port.inputs.at(0));
            if (port.kind == PartitionReadKind::Narrow) {
                require(source.id == job.result_stage && read->producer && !read->shuffle &&
                    !executions.count(read->producer->stage_id) && narrow.insert(read->producer->stage_id).second,
                    "fragment Job changed a narrow branch");
                const auto &branch = stage_definition(snapshot, read->producer->stage_id);
                const auto &task = branch.tasks.at(0);
                require(branch.exchanges.empty() && !branch.table_output && task.input_ports.size() == 1 &&
                    task.input_ports.front().kind == PartitionReadKind::Shuffle,
                    "fragment Job requires one Shuffle input per narrow branch");
                read = &task.inputs.at(task.input_ports.front().inputs.at(0));
            }
            require(read->producer && read->shuffle, "fragment Job missing Exchange producer");
            remaining.emplace(read->producer->stage_id, read->producer->port);
        }
        for (auto parent : source.parents) {
            const auto it = std::find_if(job.stages.begin(), job.stages.end(),
                [parent](const auto &candidate) { return candidate.id == parent; });
            require(it != job.stages.end() && remaining.erase({it->execution_stage, it->output_port}),
                "fragment Job changed its direct parent set");
        }
        require(remaining.empty(), "fragment Job missing a direct parent");
    }
    require(plan.stages.size() == count + narrow.size(), "fragment Job has an unbound execution stage");
}

NativeJobExecution::NativeJobExecution(std::shared_ptr<const NativeJobCompilation> compilation,
    std::shared_ptr<const ExecutionPlanSnapshot> snapshot, std::shared_ptr<StageOutputTracker> outputs, AsyncLogFile log)
    : impl_(std::make_unique<Impl>()) {
    require(compilation && snapshot && outputs && snapshot->query() == outputs->query(), "native Job missing execution owners");
    require(snapshot->plan().historical_stages.empty(),"initial native Job cannot claim AQE historical Stages");
    require(execution_plan_matches_validation(snapshot->plan(), compilation->definition), "native Job compilation differs from initial plan");
    const bool table_write = compilation->action == NativeJobCompilation::Action::TableWrite;
    const bool preparing = compilation->action == NativeJobCompilation::Action::ExchangePreparation;
    require(preparing == !compilation->preparation_stages.empty(), "native Exchange action has no exact target domain");
    require(!preparing || !compilation->make_result_observer, "Exchange preparation cannot publish a Result receipt");
    require(is_table_output(stage_definition(*snapshot,snapshot->plan().result_stage)) == table_write,
        "native Job action differs from its terminal output contract");
    require(!table_write || !compilation->make_result_observer,
        "native table Job cannot publish a query-result receipt");
    if (compilation->fragment) validate_fragment_job(*compilation, *snapshot);
    auto index = std::make_shared<StageIndex>(std::move(compilation), snapshot->plan());
    for (const auto &definition : index->job->stages) {
        require(definition.provenance && index->add(definition),
            "native Job source Stage missing provenance or duplicate identity");
    }
    for (auto id : index->job->preparation_stages) {
        const auto &group = index->groups.at(id);
        const auto &stage = snapshot->plan().stages.at(group.position);
        require(!stage.table_output && !stage.exchanges.empty(), "native Exchange action has a foreign or repeated producer");
        require(std::any_of(group.sources.begin(), group.sources.end(), [](const auto *source) {
            return source->exchange.has_value();
        }), "native Exchange target has no source Stage witness");
    }
    impl_->initial = std::move(snapshot);
    impl_->installed = impl_->initial;
    if (index->job->make_metrics_completion) impl_->prepare_metrics = index->job->make_metrics_completion();
    impl_->outputs = std::move(outputs); impl_->log = std::move(log);
    impl_->outputs->require_active();
    require(index->definitions.count(index->job->result_stage), "native Job missing final source Stage");
    require(!index->job->fragment || impl_->prepare_metrics, "fragment Job has no metrics completion adapter");
    index->validate_metrics(*impl_->initial, impl_->prepare_metrics,
        "native metrics require an unambiguous source Task role and completion adapter");
    const auto &result = *index->definitions.at(index->job->result_stage);
    require(result.execution_stage == impl_->initial->plan().result_stage && result.output_port == impl_->initial->plan().result_port &&
        (preparing ? (result.broadcast && result.exchange && !result.shuffle_id) ||
            (!result.broadcast && !result.exchange && !result.shuffle_id) :
            (!result.broadcast && !result.exchange && !result.shuffle_id)),
        "native Result/Exchange action mapping differs from its execution target");
    impl_->index = index;
    if (index->job->make_result_observer) {
        // Prepare the incomplete-close error before any producer escapes. A
        // noexcept close never allocates an exception or invents success.
        impl_->incomplete_action_error = std::make_exception_ptr(
            std::runtime_error("native Result action closed before publication"));
        impl_->result_observer = index->job->make_result_observer(impl_->initial);
        require(bool(impl_->result_observer), "native Result action observer factory returned null");
    }
}
NativeJobExecution::~NativeJobExecution() {
    if (impl_ && !impl_->closed) {
        // close() requires the owner's actual detach proof. Destruction cannot
        // manufacture it. In particular, do not call listeners or the output
        // service, or sever a still-registered source backlink here.
        impl_->event("native_job_close_required");
        // An installed observer may own explicit planning roots. Silently
        // destroying it here would bypass the required scheduler drain proof.
        // Match the planning producer's fail-stop policy for an unclosed owner.
        if (impl_->result_observer) std::terminate();
    }
}
NativeJobExecution::PlanInstallation NativeJobExecution::prepare_fragment_read(
        const AdaptivePlanState::PreparedRevision &prepared) const {
    const auto &binding = impl_->index->job->fragment;
    const auto &proof = prepared.proof();
    const auto &revision = prepared.revision();
    require(binding && binding->coalesce_result && prepared.fragment_source_count() == binding->writers.size() &&
        !impl_->closed && !impl_->publication &&
        !impl_->result_job && impl_->installed == impl_->initial && proof.base() == impl_->installed &&
        proof.snapshot() && proof.snapshot() == revision.snapshot && proof.snapshot()->query() == impl_->initial->query(),
        "fragment read revision is unauthorized or stale");
    const auto result = *binding->coalesce_result;
    require(!proof.graph_replacement() && !revision.native_job && revision.retired_stages.empty() &&
        revision.rule == AdaptiveRule::Coalesce && revision.revised_stages.size() == 1 &&
        revision.revised_stages.front() == result && proof.snapshot()->plan().result_stage == result &&
        !impl_->domains.count(result), "fragment read revision changed the Job graph");
    impl_->outputs->require_active();
    for (const auto &entry : binding->writers) {
        const auto writer = entry.first.first;
        const auto *source = prepared.fragment_source(writer);
        require(source && impl_->outputs->materialization_snapshot(writer).get() == source &&
            impl_->domains.count(writer), "fragment read revision lost its selected writer");
        impl_->domains.at(writer)->matches(*proof.snapshot());
    }
    PlanInstallation installation;
    installation.owner_ = this;
    installation.base_ = proof.base();
    installation.next_ = proof.snapshot();
    installation.base_index_ = impl_->index;
    return installation;
}

NativeJobExecution::PlanInstallation NativeJobExecution::prepare_plan(const ValidatedAdaptivePlan &proof,
        std::shared_ptr<const NativeJobCompilation> replacement) const {
    require(!impl_->closed && !impl_->index->job->fragment && (!replacement || !replacement->fragment),
        "fragment Job does not accept plan replacement");
    require(!impl_->closed && !impl_->publication && proof.base() == impl_->installed && proof.snapshot() &&
        proof.snapshot()->query() == impl_->initial->query(), "native Job replacement lost its installed version");
    impl_->outputs->require_active();
    const auto next = proof.snapshot();
    PlanInstallation result;
    result.owner_=this;result.base_=proof.base();result.next_=next;
    result.base_index_ = impl_->index;
    // Instantiated native Stages are the actual source objects already exposed
    // to scheduling/recovery. Even a still-missing output cannot thaw them.
    for (const auto &entry : impl_->domains) entry.second->matches(*next);
    if (!proof.graph_replacement()) {
        require(!replacement, "native read revision cannot replace source Stage witnesses");
        return result;
    }
    require(replacement && !impl_->result_job && impl_->preparation_jobs.empty() &&
        impl_->jobs.size() == impl_->broadcast_jobs.size() &&
        !impl_->prepared && !impl_->stages.count(impl_->index->job->result_stage),
        "native graph replacement follows Result submission or lacks compilation");
    for (const auto &entry : impl_->broadcast_jobs) {
        const auto &job = entry.second;
        const auto registered = impl_->jobs.find(job->job_id);
        const auto stage = impl_->stages.find(entry.first);
        require(registered != impl_->jobs.end() && registered->second.job == job &&
            stage != impl_->stages.end() && stage->second == job->final_stage &&
            impl_->index->definitions.at(entry.first)->broadcast,
            "native graph replacement has a foreign active Broadcast Job");
    }
    require(execution_plan_matches_validation(next->plan(), replacement->definition) &&
        replacement->action == impl_->index->job->action &&
        replacement->source_plan_selected == impl_->index->job->source_plan_selected &&
        replacement->preparation_stages == impl_->index->job->preparation_stages &&
        replacement->result_stage == impl_->index->job->result_stage,
        "native graph replacement changed Result identity or its validated definition");

    // Copy only the new graph. Fresh lowering must not register another action,
    // recreate the listener, or replace the original result observer/properties.
    auto compilation = std::make_shared<NativeJobCompilation>(*impl_->index->job);
    compilation->stages = replacement->stages;
    compilation->definition = replacement->definition;
    auto index = std::make_shared<StageIndex>(compilation, next->plan());
    const auto &definitions = index->definitions;
    for (const auto &definition : compilation->stages) {
        require(definition.provenance && !impl_->retired_stage_ids.count(definition.id) &&
            index->add(definition),
            "native graph has duplicate, retired or unsigned source Stage witnesses");
        const auto &planned = next->plan().stages.at(index->groups.at(definition.execution_stage).position);
        if (definition.id == compilation->result_stage) {
            require(!definition.broadcast && !definition.exchange && !definition.shuffle_id &&
                definition.execution_stage == next->plan().result_stage && definition.output_port == next->plan().result_port,
                "native replacement lost its unique Result mapping");
        } else {
            require(definition.exchange && definition.broadcast != bool(definition.shuffle_id),
                "native replacement Exchange Stage lacks an unambiguous Broadcast or Shuffle identity");
            const auto exchange = std::find_if(planned.exchanges.begin(),planned.exchanges.end(),[&](const auto &value) {
                return value.id == *definition.exchange && value.port == definition.output_port;
            });
            require(exchange != planned.exchanges.end() &&
                (definition.broadcast ? exchange->kind == ExchangeKind::Broadcast && exchange->buckets == 1 :
                    (exchange->kind == ExchangeKind::Hash ||
                     (exchange->kind == ExchangeKind::RoundRobin && impl_->stages.count(definition.id)))),
                "native replacement Stage differs from its actual Exchange kind or retained domain");
        }
    }
    require(definitions.count(compilation->result_stage) &&
        std::all_of(index->groups.begin(), index->groups.end(), [](const auto &entry) { return !entry.second.sources.empty(); }),
        "native replacement has incomplete execution Stage coverage");
    const bool has_metric_targets = index->validate_metrics(*next, impl_->prepare_metrics,
        "native replacement metrics lack an unambiguous source Task role or original completion adapter");
    if (has_metric_targets && compilation->make_metrics_completion && replacement->make_metrics_completion)
        native_job_detail::retain_metric_targets(*compilation, *replacement);
    for (const auto &entry : definitions) {
        std::set<int32_t> unique;
        for (auto parent : entry.second->parents) require(parent != entry.first && definitions.count(parent) &&
            unique.insert(parent).second, "native replacement has duplicate or foreign parents");
    }
    std::set<int32_t> visited, visiting;
    const std::function<void(int32_t)> visit = [&](int32_t id) {
        if (visited.count(id)) return;
        require(visiting.insert(id).second, "native replacement source Stage graph is cyclic");
        for (auto parent : definitions.at(id)->parents) visit(parent);
        visiting.erase(id); visited.insert(id);
    };
    for (const auto &entry : definitions) visit(entry.first);
    const auto same_stage = [](const NativeCompiledStage &left,const NativeCompiledStage &right) {
        return left.id == right.id && left.execution_stage == right.execution_stage &&
            left.output_port == right.output_port && left.exchange == right.exchange &&
            left.shuffle_id == right.shuffle_id && left.provenance == right.provenance &&
            left.parents == right.parents && left.broadcast == right.broadcast;
    };
    for (const auto &entry : impl_->stages) {
        const auto found = definitions.find(entry.first);
        require(found != definitions.end() && same_stage(*impl_->index->definitions.at(entry.first),*found->second),
            "native graph replacement changed an instantiated source Stage or its parents");
    }
    auto retired = impl_->retired_stage_ids;
    for (const auto &entry : impl_->index->definitions) if (!definitions.count(entry.first)) retired.insert(entry.first);
    // All allocations and validation precede publication. The enclosing DAG
    // callback owns installation failure; no private rollback/output authority.
    // Result I/O workers borrow Stage-role metadata while healthy prefix Tasks
    // complete. Publish the immutable version without racing those readers;
    // the original metrics adapter/ledger is never recreated by replanning.
    result.next_index_ = std::move(index);
    result.retired_stage_ids_=std::move(retired);
    return result;
}
void NativeJobExecution::install_plan(PlanInstallation prepared) {
    require(prepared.owner_==this && !impl_->closed && prepared.base_==impl_->installed &&
        prepared.base_index_ == impl_->index,"native Job installation receipt is stale or foreign");
    if (const auto &fragment = impl_->index->job->fragment) {
        require(fragment->coalesce_result && !impl_->publication && !impl_->result_job &&
            !impl_->domains.count(*fragment->coalesce_result), "fragment Result already started");
    }
    if (prepared.next_index_) {
        std::atomic_store(&impl_->index, std::move(prepared.next_index_));
        impl_->retired_stage_ids.swap(prepared.retired_stage_ids_);
    }
    impl_->installed.swap(prepared.next_);
}
void NativeJobExecution::before_begin(std::shared_ptr<const ExecutionPlanSnapshot> snapshot, uint32_t stage,
    uint64_t next_round, const std::vector<uint32_t> &missing) {
    require(!impl_->closed && !impl_->publication && snapshot && snapshot == impl_->installed &&
        snapshot->query() == impl_->initial->query() && next_round,
        "native Job invalid before-begin scope");
    impl_->outputs->require_active();
    const auto group = impl_->index->groups.find(stage);
    require(group != impl_->index->groups.end(), "native Job execution Stage missing");
    const auto &planned = stage_definition(*snapshot, stage, group->second.position);
    const auto &compilation = *impl_->index->job;
    if (stage == impl_->index->definitions.at(compilation.result_stage)->execution_stage) {
        // A new original DAG round invalidates only our borrowed preparation
        // view. The authoritative selection/recovery remains in OutputTracker.
        impl_->prepared.reset(); impl_->prepared_definition.reset(); impl_->prepared_results.clear();
    }
    // A full submission in plan order inherits the immutable plan's uniqueness,
    // including sparse and non-monotonic IDs. Direct callers may reorder a subset.
    const bool full = std::equal(missing.begin(), missing.end(), planned.tasks.begin(), planned.tasks.end(),
        [](uint32_t id, const PlanTask &task) { return id == task.id; });
    if (!full) {
        const bool increasing = std::adjacent_find(missing.begin(), missing.end(),
            [](uint32_t a, uint32_t b) { return a >= b; }) == missing.end();
        std::set<uint32_t> seen;
        for (auto task : missing) require(snapshot->find_task(stage, task) && (increasing || seen.insert(task).second),
            "native Stage missing subset outside current Task domain");
    }
    std::set<int32_t> visiting;
    for (const auto *mapped : group->second.sources) {
        const auto &definition = *mapped;
        auto source = impl_->ensure_stage(definition.id, snapshot, planned, visiting);
        source->observe_native_attempt(next_round, count(missing.size()));
        source->latest_info()->submission_time = now_ms();
        if (group->second.preparation && !definition.broadcast && !impl_->preparation_jobs.count(definition.id)) {
            require(impl_->next_broadcast_job_id < std::numeric_limits<int32_t>::max(), "native preparation Job id capacity");
            auto job = std::make_shared<s::ActiveJob>(impl_->next_broadcast_job_id++, source, source->call_site,
                std::make_shared<LoggingListener>(impl_->log, impl_->initial->query()), nullptr,
                compilation.properties ? compilation.properties->clone() : nullptr);
            impl_->register_job(job, &impl_->preparation_jobs);
            impl_->event("native_exchange_job_registered");
        }
        if(definition.broadcast && !impl_->broadcast_jobs.count(definition.id)) {
            require(impl_->next_broadcast_job_id<std::numeric_limits<int32_t>::max(),"native broadcast Job id capacity");
            auto job=std::make_shared<s::ActiveJob>(impl_->next_broadcast_job_id++,source,source->call_site,
                std::make_shared<BroadcastBuildListener>(impl_->log,impl_->initial->query()),nullptr,
                compilation.properties?compilation.properties->clone():nullptr);
            impl_->register_job(job, &impl_->broadcast_jobs);
            impl_->event("native_broadcast_job_registered");
        }
    }
    const auto &result = *impl_->index->definitions.at(compilation.result_stage);
    if (compilation.action == NativeJobCompilation::Action::ExchangePreparation) return;
    if (stage != result.execution_stage || impl_->result_job) return;
    require(planned.tasks.size() == missing.size(), "native Result Job initial domain is not complete");
    auto listener = compilation.make_listener ? compilation.make_listener() :
        std::make_shared<LoggingListener>(impl_->log, impl_->initial->query());
    require(bool(listener), "native Job listener factory returned null");
    auto final = impl_->stages.at(result.id);
    auto job = std::make_shared<s::ActiveJob>(0, final, final->call_site, std::move(listener), nullptr,
        compilation.properties ? compilation.properties->clone() : nullptr);
    impl_->register_job(job);
    impl_->result_job = job;
    impl_->event("native_job_registered");
    if (compilation.registered) {
        try { compilation.registered(job); }
        catch (...) { impl_->action_failed(std::current_exception()); }
    }
}
MaterializedBlocks::Producers NativeJobExecution::Impl::ordered_selection(
    uint32_t stage, const Materialization &materialization) const {
    require(materialization.generation && materialization.statistics.query_id == initial->query() &&
        materialization.statistics.stage_id == stage && materialization.statistics.plan_sha256 == initial->sha256(),
        "native Job materialization differs from its original Stage");
    const auto &parts = domains.at(stage)->partitions();
    const auto &producers = materialization.blocks.producers;
    const auto &attempts = materialization.statistics.selected;
    require(parts.size() == producers.size() && parts.size() == attempts.size(),
        "native Job result selection incomplete");
    // MaterializationState and its statistics both sort by unique Task ID.
    // Output IDs follow plan order, which may differ even for a frozen Stage.
    MaterializedBlocks::Producers ordered;
    ordered.reserve(parts.size());
    for (size_t i = 0; i < parts.size(); ++i) {
        const auto id = parts[i].task_id;
        size_t position = i;
        if (attempts[i].task_id != id) {
            const auto found = std::lower_bound(attempts.begin(), attempts.end(), id,
                [](const TaskIdentity &attempt, uint32_t task) { return attempt.task_id < task; });
            require(found != attempts.end() && found->task_id == id, "native Job missing dense result output");
            position = size_t(found - attempts.begin());
        }
        const auto &selected = producers[position];
        require(selected && selected->identity.query_id == initial->query() &&
            selected->identity.stage_id == stage && selected->identity.task_id == id &&
            !selected->table_output, "native Job invalid selected result");
        const auto current = outputs->find(stage, id);
        require(current && current->local.identity == selected->identity && attempts[position] == selected->identity,
            "native Job selected Attempt is no longer current");
        ordered.push_back(selected);
    }
    return ordered;
}
void NativeJobExecution::stage_completed(uint32_t stage, uint64_t round) {
    require(!impl_->closed && round, "native Stage completion outside accepted round");
    const auto group = impl_->index->groups.find(stage);
    if (group == impl_->index->groups.end()) return;
    const auto &sources = group->second.sources;
    // Check the entire round before recording any completion. Preserve the
    // original compilation order within the ordinary and broadcast passes.
    for (const auto *source : sources) {
        const auto found = impl_->stages.find(source->id);
        require(found != impl_->stages.end(), "native Stage completed before registration");
        require(found->second->native_round() && *found->second->native_round() == round,
            "native Stage completion differs from actual accepted DAG round");
    }
    // All mapped source identities observe this same accepted execution round.
    for (const auto *source : sources) if (!source->broadcast)
        impl_->stages.at(source->id)->latest_info()->completion_time = now_ms();
    // Sources in this completion share the same frozen domain. Recheck the
    // tracker's snapshot after each listener and never reuse across rounds.
    std::shared_ptr<const Materialization> validated;
    MaterializedBlocks::Producers ordered;
    for (const auto *source : sources) if (source->broadcast) {
        const auto found = impl_->broadcast_jobs.find(source->id);
        require(found != impl_->broadcast_jobs.end(), "native broadcast completed without its collection Job");
        const auto job = found->second;
        const auto materialized = impl_->outputs->materialization_snapshot(stage);
        require(materialized && materialized->blocks.producers.size() == size_t(job->num_partitions),
            "native broadcast collection requires a complete accepted materialization");
        if (validated != materialized) {
            ordered = impl_->ordered_selection(stage, *materialized);
            validated = materialized;
        }
        job->final_stage->latest_info()->completion_time = now_ms();
        std::fill(job->finished.begin(), job->finished.end(), true);
        job->num_finished = job->num_partitions;
        impl_->unlink(job);
        impl_->broadcast_jobs.erase(found);
        for (size_t i = 0; i < ordered.size(); ++i)
            job->listener->task_succeeded(count(i), BroadcastBuildReceipt{uint32_t(i), ordered[i]});
        impl_->event("native_broadcast_job_completed");
    }
}
void NativeJobExecution::exchanges_prepared(const PreparedExchangeOutputs &receipt) {
    require(!impl_->closed && !impl_->publication && !impl_->result_job &&
        impl_->index->job->action == NativeJobCompilation::Action::ExchangePreparation,
        "native Exchange completion outside preparation action");
    impl_->outputs->require_active();
    const auto &outputs = receipt.outputs;
    require(receipt.definition == impl_->installed && outputs.size() == impl_->index->job->preparation_stages.size(),
        "native Exchange completion differs from preparation targets");
    // The receipt keeps snapshots alive, but invalidation revokes readiness.
    // Check every target, including cache hits without a registered Job.
    std::optional<uint32_t> previous;
    for (const auto &source : outputs) {
        require(source && source->generation, "native Exchange completion has no materialization");
        const auto id = source->statistics.stage_id;
        const auto group = impl_->index->groups.find(id);
        require((!previous || *previous < id) && group != impl_->index->groups.end() && group->second.preparation,
            "native Exchange completion differs from preparation targets");
        require(impl_->outputs->materialization(id) == source.get(),
            "native Exchange completion has no current complete selection");
        previous = id;
    }
    while (!impl_->preparation_jobs.empty()) {
        const auto entry = *impl_->preparation_jobs.begin();
        const auto &definition = *impl_->index->definitions.at(entry.first);
        const auto source = std::lower_bound(outputs.begin(), outputs.end(), definition.execution_stage,
            [](const auto &value, uint32_t id) { return value->statistics.stage_id < id; });
        require(source != outputs.end() && (*source)->statistics.stage_id == definition.execution_stage,
            "native Exchange Job has no prepared output");
        const auto job = entry.second;
        std::fill(job->finished.begin(), job->finished.end(), true);
        job->num_finished = job->num_partitions;
        impl_->unlink(job);
        impl_->preparation_jobs.erase(entry.first);
        job->listener->task_succeeded(0, *source);
    }
    impl_->publication = true; // Preparation handoff only; no result publication.
    impl_->event("native_exchange_preparation_completed");
}
const NativeCompiledStage &NativeJobExecution::Impl::result_for_preparation(
    const std::shared_ptr<const ExecutionPlanSnapshot> &snapshot, NativeJobCompilation::Action action) const {
    require(!closed && !publication && result_job && snapshot && snapshot == installed &&
        index->job->action == action, "native Job result preparation outside active scope");
    outputs->require_active();
    const auto &definition = *index->definitions.at(index->job->result_stage);
    domains.at(definition.execution_stage)->matches(*snapshot);
    completed_result_round("native Result Stage has no accepted completed round");
    return definition;
}
void NativeJobExecution::prepare_result(std::shared_ptr<const ExecutionPlanSnapshot> snapshot,
    std::shared_ptr<const Materialization> materialization) {
    const auto &definition = impl_->result_for_preparation(snapshot, NativeJobCompilation::Action::Result);
    require(materialization && snapshot->plan().result_stage == definition.execution_stage &&
        snapshot->plan().result_port == definition.output_port &&
        impl_->outputs->materialization_snapshot(definition.execution_stage) == materialization,
        "native Job result is not the current original materialization");
    if (lemo_query_trace_enabled()) trace_single_hash_output(snapshot->plan(), *impl_->index->job, *impl_->outputs);
    impl_->prepared_results = impl_->ordered_selection(definition.execution_stage, *materialization);
    impl_->prepared = std::move(materialization);
    impl_->prepared_definition = std::move(snapshot);
}
void NativeJobExecution::prepare_table_result(std::shared_ptr<const ExecutionPlanSnapshot> snapshot) {
    const auto &definition = impl_->result_for_preparation(snapshot, NativeJobCompilation::Action::TableWrite);
    const auto &stage = stage_definition(*snapshot, definition.execution_stage);
    require(snapshot->plan().result_stage == stage.id && snapshot->plan().result_port == definition.output_port &&
        is_table_output(stage) && impl_->outputs->ready(stage.id),
        "native table Job has no complete selected output");
    // Table outputs live in the tracker without an Exchange materialization.
    std::vector<std::shared_ptr<const ResultManifest>> ordered;
    ordered.reserve(stage.tasks.size());
    for (const auto &task : stage.tasks) {
        const auto *selected = impl_->outputs->find(stage.id, task.id);
        require(selected && selected->local.table_output && selected->local.identity.query_id == snapshot->query() &&
            selected->local.identity.stage_id == stage.id && selected->local.identity.task_id == task.id,
            "native table Job has an invalid selected Attempt");
        ordered.push_back(std::make_shared<const ResultManifest>(selected->local));
    }
    impl_->prepared_results.swap(ordered);
    impl_->prepared_definition = std::move(snapshot);
}
void NativeJobExecution::published(const FileFingerprint &receipt, bool remote) noexcept {
    if (impl_->closed || impl_->publication) return;
    uint64_t round = 0;
    try {
        require(impl_->index->job->action == NativeJobCompilation::Action::Result &&
            impl_->result_job && impl_->prepared && impl_->prepared_definition && receipt.sha256.size() == 64 &&
            (!impl_->index->job->fragment || impl_->prepared_definition == impl_->installed) &&
            receipt.sha256.find_first_not_of("0123456789abcdef") == std::string::npos,
            "native Job publication missing prepared receipt");
        round = impl_->completed_result_round("native Job publication missing completed source round");
    } catch (...) { impl_->action_failed(std::current_exception()); return; }
    auto definition = std::move(impl_->prepared_definition);
    impl_->complete_partitions("native_job_succeeded", [&](uint32_t id, const auto &selected) {
        return NativeResultPartitionReceipt{id, selected, definition, round, receipt, remote};
    });
    // The final listener can still fail after JobEnd. Observe only after every
    // original callback attempt, outside scheduler locks and after publication.
    if (!impl_->result_observer || impl_->action_notified) return;
    try {
        impl_->finish_action(NativeResultActionPublication{std::move(definition), round, receipt, remote},
            impl_->action_error);
    } catch (...) {
        // Receipt allocation may fail after durable publication. Preserve that
        // publication and deliver the existing first action failure instead.
        impl_->action_failed(std::current_exception());
        impl_->finish_action({}, impl_->action_error);
    }
}
void NativeJobExecution::table_handed_off() noexcept {
    if (impl_->closed || impl_->publication) return;
    uint64_t round = 0;
    try {
        require(impl_->index->job->action == NativeJobCompilation::Action::TableWrite &&
            impl_->result_job && impl_->prepared_definition && !impl_->result_observer,
            "native table Job handoff missing its prepared selection");
        round = impl_->completed_result_round("native table Job handoff missing completed source round");
    } catch (...) { impl_->action_failed(std::current_exception()); return; }
    // Only the computation action is complete. The caller still has to commit
    // this exact selected set through the original table transaction owner.
    const auto definition = std::move(impl_->prepared_definition);
    impl_->complete_partitions("native_table_job_handed_off", [&](uint32_t id, const auto &selected) {
        return NativeTablePartitionReceipt{id, selected, definition, round};
    });
    impl_->prepared.reset();
}
void NativeJobExecution::close(std::exception_ptr error) noexcept {
    if (impl_->closed) return;
    impl_->closed = true;
    // The owner has detached the scheduler. Unlink every remaining Job before
    // calling arbitrary failure observers, including after partial registration.
    while (!impl_->jobs.empty()) {
        auto job = impl_->jobs.begin()->second.job;
        impl_->unlink(job);
        if (error && !impl_->publication) {
            try { job->listener->job_failed(error); }
            catch (...) { impl_->action_failed(std::current_exception()); }
        }
    }
    impl_->finish_action({}, error ? error :
        (impl_->action_error ? impl_->action_error : impl_->incomplete_action_error));
    // Only this explicit post-detach fence may release an observer's external
    // planning handles; terminal notification alone is not a drain proof.
    impl_->result_observer.reset();
    impl_->broadcast_jobs.clear();
    impl_->preparation_jobs.clear();
    impl_->prepared_results.clear(); impl_->prepared.reset(); impl_->prepared_definition.reset();
    impl_->event(error ? "native_job_closed_failure" : "native_job_closed");
    // External Job/Stage references retain their immutable provenance/parents.
    // Availability continues through the original (now retired) Shuffle scope.
    impl_->stages.clear(); impl_->domains.clear();
}
std::function<bool()> NativeJobExecution::prepare_task_metrics(const TaskSpec &spec, const ResultManifest &result) const {
    if (result.metrics.empty()) return {};
    if (!impl_->prepare_metrics) throw std::logic_error("native Job has no metrics completion adapter");
    const auto index = std::atomic_load(&impl_->index);
    const auto role = index->role(spec.identity.stage_id);
    if (role == StageIndex::Role::Ambiguous) throw std::logic_error("native metrics Task has ambiguous source Stage kind");
    return impl_->prepare_metrics(spec, result, role == StageIndex::Role::Result);
}
std::shared_ptr<const scheduler::ActiveJob> NativeJobExecution::job() const { return impl_->result_job; }
std::exception_ptr NativeJobExecution::action_failure() const { return impl_->action_error; }
} // namespace lemo
