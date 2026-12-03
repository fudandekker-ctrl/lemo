#include "lemo/master/output_tracker.hpp"
#include "lemo/common/fingerprint.hpp"
#include "lemo/plan/comparison.hpp"
#include <algorithm>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace lemo {
void OutputTracker::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, const ValidatedAdaptivePlan *validated) {
    if (!materializations_.plan_) throw std::invalid_argument("output tracker: query outputs released");
    for (auto id : stages) {
        if (borrowed_.count(id)) throw std::invalid_argument("adaptive revision changes a borrowed producer");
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
        if (borrowed_.count(id)) throw std::invalid_argument("source graph changes a borrowed producer");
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
    for (const auto &entry : stages_) if (!next.count(entry.first) && !retired.count(entry.first))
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
void validate_locations(SelectedTaskOutput &value, bool index = true) {
    const auto &id = value.local.identity;
    const auto object = remote_task_key(id);
    require(!value.worker.incarnation.empty() && value.worker.endpoint.port!=0,"missing producing Worker");
    require(value.sha256.size()==value.local.outputs.size(),"missing output hashes");
    for (const auto &hash:value.sha256) require(digest(hash),"invalid output hash");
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
SelectedTaskOutput OutputTracker::prepare_selected(const TaskSpec &spec, SelectedTaskOutput value) {
    if (!spec.sparse_shuffle) return value;
    validate_result_receipt(spec, value.local);
    validate_locations(value, false);
    auto empty = std::make_shared<EmptyShuffleBuckets>();
    std::vector<size_t> payload;
    for (size_t i = 0; i < value.local.outputs.size(); ++i) {
        const auto &output = value.local.outputs[i];
        if (!empty_shuffle_output(spec, output) || !value.sources[i].fallback_key.empty()) {
            payload.push_back(i);
            continue;
        }
        static const auto empty_digest = fingerprint_bytes("").sha256;
        require(output.path == std::filesystem::path("/objects") / value.sources[i].key,
            "invalid empty Shuffle output location");
        require(value.sha256[i] == empty_digest, "invalid empty Shuffle output digest");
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
    if (empty->ports().empty()) return value;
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
OutputTracker::OutputTracker(const ExecutionPlan &plan, std::string query, std::string hash)
    : query_(std::move(query)), materializations_(plan,query_,hash) {
    require(!query_.empty() && digest(hash),"invalid query/plan identity");
    for (const auto &s:materializations_.plan().stages) stages_.emplace(s.id,StageOutputs{});
}
OutputTracker::OutputTracker(std::shared_ptr<const ExecutionPlanSnapshot> plan, std::string query, std::string hash)
    : query_(std::move(query)), materializations_(std::move(plan),query_,hash) {
    require(!query_.empty() && digest(hash),"invalid query/plan identity");
    for (const auto &s:materializations_.plan().stages) stages_.emplace(s.id,StageOutputs{});
}
const PlanStage &OutputTracker::stage_definition(uint32_t id) const {
    require(bool(materializations_.plan_), "query outputs released");
    const auto &stages = materializations_.plan().stages;
    const auto found=std::find_if(stages.begin(),stages.end(),[&](const auto &s){return s.id==id;});
    require(found!=stages.end(),"unknown stage");return *found;
}
const OutputTracker &OutputTracker::selection_owner(uint32_t id) const {
    const auto found = borrowed_.find(id);
    return found == borrowed_.end() ? *this : *found->second;
}
const std::map<uint32_t, std::shared_ptr<const SelectedTaskOutput>> &OutputTracker::selected_tasks(uint32_t id) const {
    return selection_owner(id).stages_.at(id).tasks;
}
void OutputTracker::borrow_stage(uint32_t id, std::shared_ptr<OutputTracker> source) {
    require(source && source.get() != this && source->query_ == query_, "foreign shared output owner");
    require(materializations_.plan_ && source->materializations_.plan_, "released shared output owner");
    require(id != materializations_.plan().result_stage && id != source->materializations_.plan().result_stage,
        "Result output cannot be borrowed as a shared producer");
    require(!borrowed_.count(id) && stages_.at(id).tasks.empty(), "shared producer already installed");
    require(plan_comparison_detail::Comparison::sequence(materializations_.plan().snapshots, source->materializations_.plan().snapshots),
        "shared producer changed fixed query header");
    std::set<uint32_t> checked;
    const auto verify = [&](const auto &self, uint32_t stage) -> void {
        if (!checked.insert(stage).second) return;
        const auto &target = stage_definition(stage), &original = source->stage_definition(stage);
        require(!is_table_output(target) && plan_comparison_detail::Comparison::same(target, original),
            "shared producer changed definition or ancestor");
        for (const auto &task : target.tasks) for (const auto &input : task.inputs)
            if (input.producer) self(self, input.producer->stage_id);
    };
    verify(verify, id);
    require(source->ready(id), "shared producer is not complete");
    // Flatten existing views so ownership cannot become cyclic. Query scope
    // supplies the lifetime; all later writes still reach this one ledger.
    const auto owner = source->borrowed_.find(id);
    if (owner != source->borrowed_.end()) source = owner->second;
    require(source.get() != this, "cyclic shared producer");
    borrowed_.emplace(id, std::move(source));
    complete(id);
}
bool OutputTracker::register_selected(SelectedTaskOutput value) {
    const auto &id=value.local.identity;
    require(id.query_id==query_,"foreign query");
    const auto borrowed = borrowed_.find(id.stage_id);
    if (borrowed != borrowed_.end()) return borrowed->second->register_selected(std::move(value));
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
    latest_[key]=id.attempt_id;outputs.tasks.emplace(id.task_id,std::make_shared<const SelectedTaskOutput>(std::move(value)));++epoch_;
    return true;
}
const SelectedTaskOutput *OutputTracker::selected(uint32_t id,uint32_t task) const {
    stage_definition(id);const auto &tasks=selected_tasks(id);const auto found=tasks.find(task);
    return found==tasks.end()?nullptr:found->second.get();
}
size_t OutputTracker::selected_count(uint32_t id) const {stage_definition(id);return selected_tasks(id).size();}
const Materialization *OutputTracker::complete(uint32_t id) {
    const auto &planned=stage_definition(id);auto &outputs=stages_.at(id);
    const auto borrowed = borrowed_.find(id);
    if (borrowed != borrowed_.end()) {
        borrowed->second->complete(id);
        const auto epoch = borrowed->second->epoch();
        const auto previous = borrowed_epochs_.find(id);
        if (previous == borrowed_epochs_.end() || previous->second != epoch) {
            MaterializedBlocks manifests;
            for (const auto &entry : selected_tasks(id)) {
                manifests.producers.emplace_back(entry.second, &entry.second->local);
                if (entry.second->empty_) manifests.empty_.emplace(entry.first, entry.second->empty_);
            }
            materializations_.build(id, manifests);
            borrowed_epochs_[id] = epoch;
        }
        return materializations_.ready(id);
    }
    require(outputs.tasks.size()==planned.tasks.size(),"incomplete stage");
    if (outputs.ready) return materializations_.ready(id);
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
    outputs.ready=true;return view;
}
std::shared_ptr<const Materialization> OutputTracker::materialization_snapshot(uint32_t id) const {
    if (borrowed_.count(id)) const_cast<OutputTracker *>(this)->complete(id);
    require(ready(id),"stage not ready");return materializations_.snapshot(id);
}
bool OutputTracker::ready(uint32_t id) const {stage_definition(id);return selection_owner(id).stages_.at(id).ready;}
const Materialization *OutputTracker::materialization(uint32_t id) const {
    if (borrowed_.count(id)) const_cast<OutputTracker *>(this)->complete(id);
    require(ready(id),"stage not ready");return materializations_.ready(id);
}
std::vector<SelectedTaskOutput> OutputTracker::stage_outputs(uint32_t id) const {
    require(ready(id),"stage not ready");std::vector<SelectedTaskOutput> result;
    for (const auto &task:stage_definition(id).tasks) result.push_back(*selected_tasks(id).at(task.id));
    return result;
}
std::optional<TrackedOutputBlock> OutputTracker::block(const ProducerPartition &ref) const {
    require(!is_table_output(stage_definition(ref.stage_id)),"table handoff is not an Exchange block");
    require(ready(ref.stage_id),"stage not ready for binding");
    const auto *producer=selected(ref.stage_id,ref.task_id);
    if (!producer) return {};
    if (producer->is_compact_empty(ref.port, ref.partition)) {
        static const auto empty_digest = fingerprint_bytes("").sha256;
        const auto object = remote_task_key(producer->local.identity) + output_suffix(ref.port, ref.partition);
        return TrackedOutputBlock{producer->local.identity,
            {ref.partition, std::filesystem::path("/objects") / object, 0, 0, ref.port},
            {producer->worker.endpoint, object, 0, {}, {}, InputOrigin::ExchangeOutput}, empty_digest, selection_owner(ref.stage_id).epoch_};
    }
    const auto index=producer->output_index(ref.port,ref.partition);
    return TrackedOutputBlock{producer->local.identity,producer->local.outputs.at(index),producer->sources.at(index),producer->sha256.at(index),selection_owner(ref.stage_id).epoch_};
}
bool OutputTracker::invalidate(const TaskIdentity &id) {
    if (id.query_id!=query_) return false;
    const auto borrowed = borrowed_.find(id.stage_id);
    if (borrowed != borrowed_.end()) return borrowed->second->invalidate(id);
    const auto found=stages_.find(id.stage_id);if(found==stages_.end())return false;
    auto &outputs=found->second;const auto current=outputs.tasks.find(id.task_id);
    if(current==outputs.tasks.end() || !(current->second->local.identity==id))return false;
    require(epoch_!=std::numeric_limits<uint64_t>::max(),"epoch overflow");
    invalidated_.emplace(id.stage_id,id.task_id,id.attempt_id);
    materializations_.discard(id.stage_id);outputs.ready=false;outputs.tasks.erase(current);++epoch_;return true;
}
std::vector<TaskIdentity> OutputTracker::outputs_on_worker(const Endpoint &endpoint,const std::string &incarnation) const {
    std::vector<TaskIdentity> result;
    for(const auto &s:stages_)for(const auto &entry:selected_tasks(s.first)) {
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
            for (const auto &selected : selected_tasks(ref.stage_id))
                result.emplace(std::make_pair(ref.stage_id,selected.first),selected.second);
            continue;
        }
        const auto key = std::make_pair(ref.stage_id, ref.task_id);
        if (result.count(key)) continue;
        require(!is_table_output(stage_definition(ref.stage_id)), "table handoff is not an Exchange block");
        require(ready(ref.stage_id), "stage not ready for binding");
        const auto &tasks = selected_tasks(ref.stage_id);
        const auto selected = tasks.find(ref.task_id);
        require(selected != tasks.end(), "missing selected producer");
        result.emplace(key, selected->second);
    }
    return result;
}
void OutputTracker::release() {
    borrowed_.clear();
    borrowed_epochs_.clear();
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
