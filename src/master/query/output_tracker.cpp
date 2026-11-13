#include "cspark/master/output_tracker.hpp"
#include <algorithm>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace cspark {
void OutputTracker::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, const ValidatedAdaptivePlan *validated) {
    if (!materializations_.plan_) throw std::invalid_argument("output tracker: query outputs released");
    for (auto id : stages) {
        if (ready(id)) throw std::invalid_argument("adaptive stage already complete");
        for (const auto &entry : latest_) if (entry.first.first == id)
            throw std::invalid_argument("adaptive stage has selected attempts");
    }
    materializations_.replace_unstarted_tasks(plan, stages, validated);
}
namespace {
void require(bool ok, const char *message) {
    if (!ok) throw std::invalid_argument(std::string("output tracker: ") + message);
}
bool digest(const std::string &value) {
    return value.size()==64 && value.find_first_not_of("0123456789abcdef")==std::string::npos;
}
std::string metadata(const SelectedTaskOutput &value) {
    std::ostringstream out;
    out << value.sources.size() << ' ' << value.sha256.size() << ' '
        << encode_result_manifest(value.local) << std::quoted(value.worker.endpoint.str())
        << std::quoted(value.worker.incarnation) << std::quoted(value.worker.registration);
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
bool OutputTracker::register_selected(SelectedTaskOutput value) {
    const auto &id=value.local.identity;
    require(id.query_id==query_,"foreign query");
    const auto &planned=stage_definition(id.stage_id);
    const auto task=materializations_.plan_->find_task(planned.id,id.task_id);
    require(task!=nullptr,"unknown task");
    validate_result_layout(materializations_.plan_->task_base(planned.id,task->native_variant)->bind(*task,id,"/validate"),value.local);
    require(!value.worker.incarnation.empty() && value.worker.endpoint.port!=0,"missing producing Worker");
    require(value.sha256.size()==value.local.outputs.size(),"missing output hashes");
    for (const auto &hash:value.sha256) require(digest(hash),"invalid output hash");
    require(value.sources.size()==value.local.outputs.size(),"missing output locations");
    value.output_indices.clear();
    for (size_t i=0;i<value.sources.size();++i) {
        const auto &source=value.sources[i];const auto &file=value.local.outputs[i];
        require(source.owner.str()==value.worker.endpoint.str() && source.key==remote_task_key(id)+
            output_suffix(file.port,file.partition) && source.bytes==file.bytes && source.parquet_parts==file.parquet_parts && source.format==file.format &&
            source.origin==InputOrigin::ExchangeOutput,"output location mismatch");
        require(source.fallback_key.empty() || source.fallback.port!=0,"missing fallback endpoint");
        require(value.output_indices.emplace(std::make_pair(file.port,file.partition),i).second,"duplicate output port/partition");
    }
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
    stage_definition(id);const auto &tasks=stages_.at(id).tasks;const auto found=tasks.find(task);
    return found==tasks.end()?nullptr:found->second.get();
}
size_t OutputTracker::selected_count(uint32_t id) const {stage_definition(id);return stages_.at(id).tasks.size();}
const Materialization *OutputTracker::complete(uint32_t id) {
    const auto &planned=stage_definition(id);auto &outputs=stages_.at(id);
    require(outputs.tasks.size()==planned.tasks.size(),"incomplete stage");
    if (outputs.ready) return materializations_.ready(id);
    const Materialization *view=nullptr;
    if (!is_table_output(planned)) {
        MaterializedBlocks::Producers manifests;
        for (const auto &task:planned.tasks) {
            const auto &selected = outputs.tasks.at(task.id);
            manifests.emplace_back(selected, &selected->local);
        }
        view=&materializations_.build(id,manifests);
    }
    outputs.ready=true;return view;
}
std::shared_ptr<const Materialization> OutputTracker::materialization_snapshot(uint32_t id) const {
    require(ready(id),"stage not ready");return materializations_.snapshot(id);
}
bool OutputTracker::ready(uint32_t id) const {stage_definition(id);return stages_.at(id).ready;}
const Materialization *OutputTracker::materialization(uint32_t id) const {
    require(ready(id),"stage not ready");return materializations_.ready(id);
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
    const auto index=producer->output_index(ref.port,ref.partition);
    return TrackedOutputBlock{producer->local.identity,producer->local.outputs.at(index),producer->sources.at(index),producer->sha256.at(index),epoch_};
}
bool OutputTracker::invalidate(const TaskIdentity &id) {
    if (id.query_id!=query_) return false;
    const auto found=stages_.find(id.stage_id);if(found==stages_.end())return false;
    auto &outputs=found->second;const auto current=outputs.tasks.find(id.task_id);
    if(current==outputs.tasks.end() || !(current->second->local.identity==id))return false;
    require(epoch_!=std::numeric_limits<uint64_t>::max(),"epoch overflow");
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
    materializations_.plan_.reset();
    query_.clear();
}
} // namespace cspark
