#include "lemo/master/output_tracker.hpp"
#include "lemo/adaptive/output_statistics.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/plan/comparison.hpp"
#include <algorithm>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace lemo {
void OutputTracker::begin_job(std::shared_ptr<const ExecutionPlanSnapshot> next) {
    if(!next || next->query()!=query_ || !materializations_.plan_)
        throw std::invalid_argument("SQL Job changed its execution domain");
    auto retained=stages_;
    // Save the installed definition, including any AQE revisions, before the
    // next Job can omit this Exchange. Older absent Exchanges stay untouched.
    for (const auto &stage : materializations_.plan().stages) {
        if (stage.exchanges.empty()) retained.erase(stage.id);
        else retained.at(stage.id).definition = materializations_.plan_;
    }
    for(const auto &stage:next->plan().stages) {
        StageOutputs value;
        const auto prior=stages_.find(stage.id);
        if(prior!=stages_.end()) {
            const auto &definition=stage_definition(stage.id);
            if(stage.exchanges.empty() || !plan_comparison_detail::Comparison::same(definition,stage))
                throw std::invalid_argument("SQL Job reused a Stage identity with another definition");
            value.tasks=prior->second.tasks;
        }
        retained[stage.id]=std::move(value);
    }
    auto digest=next->sha256();
    stages_.swap(retained);
    for(auto it=latest_.begin();it!=latest_.end();) {
        if(!stages_.count(it->first.first))it=latest_.erase(it);else ++it;
    }
    materializations_.plan_=std::move(next);
    materializations_.digest_=std::move(digest);
    // Availability is always derived from the retained selections. New Job
    // statistics receive a fresh generation; old snapshots never certify it.
    materializations_.ready_.clear();
}
void OutputTracker::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, const ValidatedAdaptivePlan *validated) {
    if (!materializations_.plan_) throw std::invalid_argument("output tracker: query outputs released");
    for (auto id : stages) {
        if (ready(id)) throw std::invalid_argument("adaptive stage already complete");
        for (const auto &entry : latest_) if (entry.first.first == id)
            throw std::invalid_argument("adaptive stage has selected attempts");
    }
    materializations_.replace_unstarted_tasks(plan, stages, validated);
}
void OutputTracker::replace_unstarted_graph(const ValidatedAdaptivePlan &proof, const std::vector<uint32_t> &revised) {
    if (!materializations_.plan_ || proof.base() != materializations_.plan_ || !proof.graph_replacement())
        throw std::invalid_argument("output tracker: source graph has another installed base");
    const std::set<uint32_t> changed(revised.begin(),revised.end());
    const std::set<uint32_t> retired(proof.retired_stages().begin(),proof.retired_stages().end());
    if (changed.size() != revised.size() || retired.size() != proof.retired_stages().size())
        throw std::invalid_argument("output tracker: duplicate source graph domain");
    std::map<uint32_t,const PlanStage *> next;
    for (const auto &stage : proof.snapshot()->plan().stages) next.emplace(stage.id,&stage);
    const auto empty = [&](uint32_t id) {
        const auto found = stages_.find(id);
        if (found != stages_.end() && (found->second.ready || !found->second.tasks.empty()))
            throw std::invalid_argument("output tracker: source graph changes selected output");
        for (const auto &entry : latest_) if (entry.first.first == id)
            throw std::invalid_argument("output tracker: source graph reuses selected Attempt identity");
    };
    std::map<uint32_t,StageOutputs> additions;
    for (const auto &entry : next) if (!stages_.count(entry.first)) {
        if (!changed.count(entry.first) || retired_stage_ids_.count(entry.first))
            throw std::invalid_argument("output tracker: source graph has an undeclared or retired new Stage");
        empty(entry.first);
        additions.emplace(entry.first,StageOutputs{});
    }
    for (auto id : changed) {
        if (!next.count(id) || retired.count(id)) throw std::invalid_argument("output tracker: invalid revised Stage");
        empty(id);
    }
    for (const auto &stage : materializations_.plan().stages) if (!next.count(stage.id) && !retired.count(stage.id))
        throw std::invalid_argument("output tracker: source graph omitted an undeclared Stage");
    for (auto id : retired) {
        if (!stages_.count(id) || next.count(id)) throw std::invalid_argument("output tracker: invalid retired Stage");
        empty(id);
    }
    auto retired_ids = retired_stage_ids_;
    retired_ids.insert(retired.begin(),retired.end());
    materializations_.replace_unstarted_graph(proof,revised);
    // Node transfer preserves all retained selection owners without copying
    // their maps or allocating after the materialization version has advanced.
    stages_.merge(additions);
    for (auto id : retired) stages_.erase(id);
    retired_stage_ids_.swap(retired_ids);
}
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("output tracker: ") + message);
}
bool digest(const std::string &value) {
    return value.size()==64 && value.find_first_not_of("0123456789abcdef")==std::string::npos;
}
void validate_producer(const SchedulingWorker &worker, const ResultManifest &receipt,
        const std::vector<std::string> &hashes) {
    require(!worker.incarnation.empty() && worker.endpoint.port != 0, "missing producing Worker");
    require(hashes.size() == receipt.outputs.size(), "missing output hashes");
    for (const auto &hash : hashes) require(digest(hash), "invalid output hash");
}
void validate_locations(SelectedTaskOutput &value, bool index = true) {
    const auto &id = value.local.identity;
    const auto object = remote_task_key(id);
    validate_producer(value.worker, value.local, value.sha256);
    require(value.sources.size()==value.local.outputs.size(),"missing output locations");
    value.output_indices.clear();
    for (size_t i=0;i<value.sources.size();++i) {
        const auto &source=value.sources[i];const auto &file=value.local.outputs[i];
        require(source.owner.str()==value.worker.endpoint.str() && source.key==object+
            output_suffix(file.port,file.partition) && source.bytes==file.bytes && source.parquet_parts==file.parquet_parts && source.format==file.format &&
            source.origin==InputOrigin::ExchangeOutput,"output location mismatch");
        require(source.fallback_key.empty() || source.fallback.port!=0,"missing fallback endpoint");
        if (index) require(value.output_indices.emplace(std::make_pair(file.port,file.partition),i).second,"duplicate output port/partition");
    }
}
std::string metadata(const SelectedTaskOutput &value) {
    std::ostringstream out;
    out << value.sources.size() << ' ' << value.sha256.size() << ' ';
    if (!value.local.outputs.empty()) out << encode_result_manifest(value.local);
    out << std::quoted(value.worker.endpoint.str())
        << std::quoted(value.worker.incarnation) << std::quoted(value.worker.registration);
    if (const auto *empty = value.empty_buckets()) {
        for (const auto &entry : empty->ports()) {
            out << ' ' << entry.first << ' ' << entry.second.buckets;
            for (auto word : entry.second.words) out << ' ' << word;
        }
    }
    for (const auto &source:value.sources)
        out << std::quoted(source.owner.str()) << std::quoted(source.key) << source.bytes << ' '
            << std::quoted(source.fallback.str()) << std::quoted(source.fallback_key) << static_cast<int>(source.origin);
    for (const auto &hash:value.sha256) out << std::quoted(hash);
    return out.str();
}
}
size_t SelectedTaskOutput::output_index(uint32_t port,uint32_t partition) const {
    const auto found=output_indices.find({port,partition});
    require(found!=output_indices.end(),"unknown output port/partition");
    return found->second;
}
bool SelectedTaskOutput::is_compact_empty(uint32_t port, uint32_t partition) const {
    return empty_ && empty_->contains(port, partition);
}
std::shared_ptr<const EmptyShuffleBuckets> OutputTracker::compact_buckets(const TaskSpec &spec,
        const ResultManifest &receipt, const std::vector<std::string> &hashes,
        const std::vector<RemoteFile> *sources, std::vector<size_t> &payload) {
    validate_result_receipt(spec, receipt);
    auto empty = std::make_shared<EmptyShuffleBuckets>();
    const auto key = remote_task_key(receipt.identity);
    for (size_t i = 0; i < receipt.outputs.size(); ++i) {
        const auto &output = receipt.outputs[i];
        if (!empty_shuffle_output(spec, output) || (sources && !(*sources)[i].fallback_key.empty())) {
            payload.push_back(i);
            continue;
        }
        require(output.path == std::filesystem::path("/objects") / (key + output_suffix(output.port, output.partition)),
            "invalid empty Shuffle output location");
        require(hashes[i] == empty_sha256(), "invalid empty Shuffle output digest");
        const auto port = std::find_if(spec.output_ports.begin(), spec.output_ports.end(),
            [&](const auto &entry) { return entry.port == output.port; });
        auto &bitmap = empty->ports_[output.port];
        if (!bitmap.buckets) {
            bitmap.buckets = port->buckets;
            bitmap.words.resize((port->buckets + 63) / 64);
        }
        bitmap.words[output.partition / 64] |= uint64_t{1} << (output.partition % 64);
        ++bitmap.count;
    }
    return empty->ports().empty() ? nullptr : empty;
}
SelectedTaskOutput OutputTracker::prepare_selected(const TaskSpec &spec, SelectedTaskOutput value) {
    if (!spec.sparse_shuffle) return value;
    validate_locations(value, false);
    std::vector<size_t> payload;
    auto empty = compact_buckets(spec, value.local, value.sha256, &value.sources, payload);
    if (!empty) return value;
    SelectedTaskOutput compact{{std::move(value.local.identity), {}, value.local.table_output},
        {}, std::move(value.worker), {}};
    compact.empty_ = std::move(empty);
    compact.local.outputs.reserve(payload.size());
    compact.sources.reserve(payload.size());
    compact.sha256.reserve(payload.size());
    for (auto i : payload) {
        compact.local.outputs.push_back(std::move(value.local.outputs[i]));
        compact.sources.push_back(std::move(value.sources[i]));
        compact.sha256.push_back(std::move(value.sha256[i]));
    }
    return compact;
}
SelectedTaskOutput OutputTracker::prepare_selected(const TaskSpec &spec, const ResultManifest &receipt,
        const SchedulingWorker &worker, const std::vector<std::string> &hashes) {
    // The result pool has already checked the full Attempt and object keys.
    // A compressed selection must additionally prove every omitted bucket.
    SelectedTaskOutput selected;
    selected.worker = worker;
    std::vector<size_t> payload;
    if (spec.sparse_shuffle) {
        validate_producer(worker, receipt, hashes);
        selected.empty_ = compact_buckets(spec, receipt, hashes, nullptr, payload);
    }
    if (selected.empty_) {
        selected.local.identity = receipt.identity;
        selected.local.table_output = receipt.table_output;
        selected.local.outputs.reserve(payload.size());
        selected.sha256.reserve(payload.size());
        for (auto i : payload) {
            selected.local.outputs.push_back(receipt.outputs[i]);
            selected.sha256.push_back(hashes[i]);
        }
    } else {
        selected.local = receipt;
        selected.sha256 = hashes;
    }
    selected.sources.reserve(selected.local.outputs.size());
    for (const auto &file : selected.local.outputs) {
        selected.sources.push_back({worker.endpoint, file.path.filename().string(), file.bytes,
            {}, "", InputOrigin::ExchangeOutput, file.parquet_parts, file.format});
    }
    return selected;
}
OutputTracker::OutputTracker(const ExecutionPlan &plan, std::string query, std::string hash)
    : query_(std::move(query)), materializations_(plan,query_,hash) {
    require(!query_.empty() && digest(hash),"invalid query/plan identity");
    for (const auto &stage : materializations_.plan().stages) stages_.try_emplace(stage.id);
}
OutputTracker::OutputTracker(std::shared_ptr<const ExecutionPlanSnapshot> plan, std::string query, std::string hash)
    : query_(std::move(query)), materializations_(std::move(plan),query_,hash) {
    require(!query_.empty() && digest(hash),"invalid query/plan identity");
    for (const auto &stage : materializations_.plan().stages) stages_.try_emplace(stage.id);
}
const PlanStage &OutputTracker::stage_definition(uint32_t id) const {
    require(bool(materializations_.plan_), "query outputs released");
    const auto &stages = materializations_.plan().stages;
    const auto found=std::find_if(stages.begin(),stages.end(),[&](const auto &s){return s.id==id;});
    if(found!=stages.end())return *found;
    const auto retained=stages_.find(id);
    require(retained!=stages_.end() && retained->second.definition,"unknown stage");
    const auto &old=retained->second.definition->plan().stages;
    const auto saved=std::find_if(old.begin(),old.end(),[&](const auto &stage){return stage.id==id;});
    require(saved!=old.end(),"retained Stage lost its definition");return *saved;
}
bool OutputTracker::register_selected(SelectedTaskOutput value) {
    const auto &id=value.local.identity;
    require(id.query_id==query_,"foreign query");
    const auto &planned=stage_definition(id.stage_id);
    const auto task=materializations_.plan_->find_task(planned.id,id.task_id);
    require(task!=nullptr,"unknown task");
    const auto spec = materializations_.plan_->task_base(planned.id,task->native_variant)->bind(*task,id,"/validate");
    if (value.empty_) value.empty_->validate_layout(spec, value.local);
    else validate_result_receipt(spec, value.local);
    validate_locations(value);
    const auto key=std::make_pair(id.stage_id,id.task_id);
    const auto prior=latest_.find(key);
    require((prior==latest_.end() || id.attempt_id>=prior->second) &&
        !invalidated_.count({id.stage_id,id.task_id,id.attempt_id}),"stale or invalidated attempt");
    auto &outputs=stages_.at(id.stage_id);
    const auto current=outputs.tasks.find(id.task_id);
    if (current!=outputs.tasks.end()) {
        require(current->second->local.identity==id && metadata(*current->second)==metadata(value),"changed valid selection");
        return false;
    }
    require(epoch_!=std::numeric_limits<uint64_t>::max(),"epoch overflow");
    value.revoked_ = std::make_shared<std::atomic<bool>>(false);
    latest_[key]=id.attempt_id;outputs.tasks.emplace(id.task_id,std::make_shared<const SelectedTaskOutput>(std::move(value)));++epoch_;
    return true;
}
const OutputTracker::StageOutputs &OutputTracker::selections(uint32_t id) const {
    // The index follows graph adoption and retains Exchange stages across Jobs.
    require(bool(materializations_.plan_), "query outputs released");
    const auto stage = stages_.find(id);
    require(stage != stages_.end(), "unknown stage");
    return stage->second;
}
const SelectedTaskOutput *OutputTracker::selected(uint32_t id, uint32_t task) const {
    const auto &tasks = selections(id).tasks;
    const auto found = tasks.find(task);
    return found == tasks.end() ? nullptr : found->second.get();
}
size_t OutputTracker::selected_count(uint32_t id) const {
    return selections(id).tasks.size();
}
const Materialization *OutputTracker::complete(uint32_t id) {
    const auto result = try_complete(id);
    require(result.has_value(), "incomplete stage");
    return result->materialization;
}
std::optional<OutputTracker::Completion> OutputTracker::try_complete(uint32_t id) {
    const auto &planned = stage_definition(id);
    auto &outputs = stages_.at(id);
    // Registration admits one selection per planned Task. The installed
    // domain cannot be revised while any of its selections are retained.
    if (outputs.tasks.size() < planned.tasks.size()) return std::nullopt;
    require(outputs.tasks.size() == planned.tasks.size(), "incomplete stage");
    if (outputs.ready) return Completion{materializations_.ready(id), false};
    const Materialization *view=nullptr;
    if (!is_table_output(planned)) {
        MaterializedBlocks manifests;
        for (const auto &task:planned.tasks) {
            const auto &selected = outputs.tasks.at(task.id);
            manifests.producers.emplace_back(selected, &selected->local);
            if (selected->empty_) manifests.empty_.emplace(task.id, selected->empty_);
        }
        view=&materializations_.build(id,manifests);
    }
    outputs.ready = true;
    return Completion{view, true};
}
std::shared_ptr<const Materialization> OutputTracker::materialization_snapshot(uint32_t id) const {
    require(ready(id),"stage not ready");return materializations_.snapshot(id);
}
bool OutputTracker::ready(uint32_t id) const {stage_definition(id);return stages_.at(id).ready;}
const Materialization *OutputTracker::materialization(uint32_t id) const {
    require(ready(id),"stage not ready");return materializations_.ready(id);
}
std::optional<OutputStatistics> OutputTracker::statistics(const OutputStatisticsScope &scope) const {
    // The cache is built only after validating every selected Task and the
    // entire output layout. Invalidation and Job replacement discard it.
    const auto *current = materializations_.ready(scope.stage);
    if (!current || !current->generation) return {};
    const auto &stats = current->statistics;
    if (stats.query_id != query_ || stats.stage_id != scope.stage) return {};

    if (!scope.producer) {
        std::optional<ExchangeStatisticsDomain> domain;
        if (stats.selected.empty()) {
            const auto &stage = stage_definition(scope.stage);
            if (!stage.tasks.empty()) return {};
            for (const auto &exchange : stage.exchanges)
                if (exchange.port == scope.port) domain = ExchangeStatisticsDomain{0, exchange.buckets};
        }
        const auto port = read_output_port<uint64_t>(stats, scope.port, scope.partition, domain);
        if (!port) return {};
        return OutputStatistics{scope, query_, stats.plan_sha256, current->generation,
                                stats.selected.size(), port->partitions, port->summary};
    }
    StatisticsRollup total;
    size_t partitions = 0;
    const auto first = std::make_pair(scope.port, scope.partition.value_or(0));
    const auto covers = [&](const auto &key) {
        return key.first == scope.port && (!scope.partition || key.second == *scope.partition);
    };
    const auto *task = selected(scope.stage, scope.producer->task_id);
    if (!task || !(task->local.identity == *scope.producer)) return {};
    // Payload-free buckets are absent from output_indices. Only an
    // admitted empty-bucket proof can turn that absence into zero.
    const auto *empty = task->empty_buckets();
    if (scope.partition) {
        if (task->is_compact_empty(scope.port, *scope.partition)) partitions = 1;
    } else if (empty) {
        const auto port = empty->ports().find(scope.port);
        if (port != empty->ports().end()) partitions = port->second.count;
    }
    if (partitions) total.add({0, 0, {}});
    const auto &index = task->output_indices;
    auto it = index.lower_bound(first);
    for (; it != index.end() && covers(it->first); ++it) {
        const auto &file = task->local.outputs.at(it->second);
        total.add({file.rows, file.bytes, {}});
        ++partitions;
    }
    if (!partitions) return {};
    return OutputStatistics{scope, query_, stats.plan_sha256, current->generation,
                            1, partitions, total.result()};
}
std::vector<SelectedTaskOutput> OutputTracker::stage_outputs(uint32_t id) const {
    require(ready(id),"stage not ready");std::vector<SelectedTaskOutput> result;
    for (const auto &task:stage_definition(id).tasks) result.push_back(*stages_.at(id).tasks.at(task.id));
    return result;
}
std::optional<TrackedOutputBlock> OutputTracker::block(const ProducerPartition &ref) const {
    require(!is_table_output(stage_definition(ref.stage_id)),"table handoff is not an Exchange block");
    require(ready(ref.stage_id),"stage not ready for binding");
    const auto *producer=selected(ref.stage_id,ref.task_id);
    if (!producer) return {};
    if (producer->is_compact_empty(ref.port, ref.partition)) {
        const auto object = remote_task_key(producer->local.identity) + output_suffix(ref.port, ref.partition);
        return TrackedOutputBlock{producer->local.identity,
            {ref.partition, std::filesystem::path("/objects") / object, 0, 0, ref.port},
            {producer->worker.endpoint, object, 0, {}, {}, InputOrigin::ExchangeOutput}, empty_sha256(), epoch_};
    }
    const auto index=producer->output_index(ref.port,ref.partition);
    return TrackedOutputBlock{producer->local.identity,producer->local.outputs.at(index),producer->sources.at(index),producer->sha256.at(index),epoch_};
}
bool OutputTracker::invalidate(const TaskIdentity &id) {
    if (id.query_id!=query_) return false;
    const auto found=stages_.find(id.stage_id);if(found==stages_.end())return false;
    auto &outputs=found->second;const auto current=outputs.tasks.find(id.task_id);
    if(current==outputs.tasks.end() || !(current->second->local.identity==id))return false;
    require(epoch_!=std::numeric_limits<uint64_t>::max(),"epoch overflow");
    current->second->revoked_->store(true);
    invalidated_.emplace(id.stage_id,id.task_id,id.attempt_id);
    materializations_.discard(id.stage_id);outputs.ready=false;outputs.tasks.erase(current);++epoch_;return true;
}
std::vector<TaskIdentity> OutputTracker::outputs_on_worker(const Endpoint &endpoint,const std::string &incarnation) const {
    std::vector<TaskIdentity> result;
    for(const auto &s:stages_)for(const auto &entry:s.second.tasks) {
        const auto &value=*entry.second;
        if(value.worker.endpoint.str()==endpoint.str() && value.worker.incarnation==incarnation)
            result.push_back(value.local.identity);
    }
    return result;
}
OutputTracker::InputSnapshot OutputTracker::inputs(uint32_t consumer) const {
    InputSnapshot result;
    std::set<uint32_t> shared_stages;
    for (const auto &task : stage_definition(consumer).tasks) for (const auto &input : task.inputs) {
        if (!input.producer) continue;
        const auto &ref = *input.producer;
        if (input.shuffle) {
            if (!shared_stages.insert(ref.stage_id).second) continue;
            require(!is_table_output(stage_definition(ref.stage_id)), "table handoff is not an Exchange block");
            require(ready(ref.stage_id), "stage not ready for shared binding");
            for (const auto &selected : stages_.at(ref.stage_id).tasks)
                result.emplace(std::make_pair(ref.stage_id,selected.first),selected.second);
            continue;
        }
        const auto key = std::make_pair(ref.stage_id, ref.task_id);
        if (result.count(key)) continue;
        require(!is_table_output(stage_definition(ref.stage_id)), "table handoff is not an Exchange block");
        require(ready(ref.stage_id), "stage not ready for binding");
        const auto &tasks = stages_.at(ref.stage_id).tasks;
        const auto selected = tasks.find(ref.task_id);
        require(selected != tasks.end(), "missing selected producer");
        result.emplace(key, selected->second);
    }
    return result;
}
void OutputTracker::release() {
    materializations_.ready_.clear();
    materializations_.generations_.clear();
    stages_.clear();
    latest_.clear();
    invalidated_.clear();
    retired_stage_ids_.clear();
    materializations_.plan_.reset();
    query_.clear();
}
} // namespace lemo
