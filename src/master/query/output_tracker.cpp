#include "cspark/master/output_tracker.hpp"
#include <algorithm>
#include <iomanip>
#include <limits>
#include <sstream>
#include <stdexcept>

namespace cspark {
void OutputTracker::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, AqeTelemetry *telemetry, const ValidatedAdaptivePlan *validated) {
    for (auto id : stages) if (selected_count(id) != 0 || ready(id))
        throw std::invalid_argument("adaptive stage already selected");
    materializations_.replace_unstarted_tasks(plan, stages, telemetry, validated);
    AqeTelemetry::Scope install(telemetry, AqeTelemetry::TrackerInstall);
    plan_ = plan;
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
    out << value.sources.size() << ' ' << value.sha256.size() << ' ' << bool(value.publication) << ' '
        << encode_result_manifest(value.local) << std::quoted(value.worker.endpoint.str())
        << std::quoted(value.worker.incarnation) << std::quoted(value.worker.registration);
    for (const auto &source:value.sources)
        out << std::quoted(source.owner.str()) << std::quoted(source.key) << source.bytes << ' '
            << std::quoted(source.fallback.str()) << std::quoted(source.fallback_key) << static_cast<int>(source.origin);
    for (const auto &hash:value.sha256) out << std::quoted(hash);
    if (value.publication) {
        const auto &p=*value.publication;
        out << std::quoted(remote_task_key(p.identity)) << std::quoted(p.target.catalog.str())
            << std::quoted(p.target.request_id) << std::quoted(p.target.uri) << p.rows << ' ' << p.bytes
            << std::quoted(p.sha256) << std::quoted(p.worker.str()) << std::quoted(p.incarnation);
    }
    return out.str();
}
}
OutputTracker::OutputTracker(const ExecutionPlan &plan, std::string query, std::string hash)
    : plan_(plan), query_(std::move(query)), materializations_(plan_,query_,hash) {
    require(!query_.empty() && digest(hash),"invalid query/plan identity");
    for (const auto &s:plan_.stages) stages_.emplace(s.id,StageOutputs{});
}
const PlanStage &OutputTracker::stage(uint32_t id) const {
    const auto found=std::find_if(plan_.stages.begin(),plan_.stages.end(),[&](const auto &s){return s.id==id;});
    require(found!=plan_.stages.end(),"unknown stage");return *found;
}
bool OutputTracker::register_selected(SelectedTaskOutput value) {
    const auto &id=value.local.identity;
    require(id.query_id==query_,"foreign query");
    const auto &planned=stage(id.stage_id);
    const auto task=std::find_if(planned.tasks.begin(),planned.tasks.end(),[&](const auto &t){return t.id==id.task_id;});
    require(task!=planned.tasks.end() && value.local.operation==planned.operation,"unknown task/operation");
    validate_result_layout(plan_task_spec(plan_,planned,*task,id,"/validate"),value.local);
    require(!value.worker.incarnation.empty() && value.worker.endpoint.port!=0,"missing producing Worker");
    require(value.sha256.size()==value.local.outputs.size(),"missing output hashes");
    for (const auto &hash:value.sha256) require(digest(hash),"invalid output hash");
    if (value.publication) {
        const auto &p=*value.publication;
        require(is_table_output(planned) && value.sources.empty() && value.local.outputs.size()==1,
            "invalid table publication");
        const auto &file=value.local.outputs[0];
        require(p.identity==id && p.rows==file.rows && p.bytes==file.bytes && p.sha256==value.sha256[0] &&
            p.worker.str()==value.worker.endpoint.str() && p.incarnation==value.worker.incarnation,"publication identity mismatch");
    } else {
        require(value.sources.size()==value.local.outputs.size(),"missing output locations");
        for (size_t i=0;i<value.sources.size();++i) {
            const auto &source=value.sources[i];const auto &file=value.local.outputs[i];
            require(source.owner.str()==value.worker.endpoint.str() && source.key==remote_task_key(id)+
                output_suffix(planned.operation,file.port,file.partition) && source.bytes==file.bytes &&
                source.origin==InputOrigin::ExchangeOutput,"output location mismatch");
            require(source.fallback_key.empty() || source.fallback.port!=0,"missing fallback endpoint");
        }
    }
    const auto key=std::make_pair(id.stage_id,id.task_id);
    const auto prior=latest_.find(key);
    require((prior==latest_.end() || id.attempt_id>=prior->second) &&
        !invalidated_.count({id.stage_id,id.task_id,id.attempt_id}),"stale or invalidated attempt");
    auto &outputs=stages_.at(id.stage_id);
    const auto current=outputs.tasks.find(id.task_id);
    if (current!=outputs.tasks.end()) {
        require(current->second.local.identity==id && metadata(current->second)==metadata(value),"changed valid selection");
        return false;
    }
    require(epoch_!=std::numeric_limits<uint64_t>::max(),"epoch overflow");
    latest_[key]=id.attempt_id;outputs.tasks.emplace(id.task_id,std::move(value));++epoch_;
    return true;
}
const SelectedTaskOutput *OutputTracker::selected(uint32_t id,uint32_t task) const {
    stage(id);const auto &tasks=stages_.at(id).tasks;const auto found=tasks.find(task);
    return found==tasks.end()?nullptr:&found->second;
}
size_t OutputTracker::selected_count(uint32_t id) const {stage(id);return stages_.at(id).tasks.size();}
const Materialization *OutputTracker::complete(uint32_t id) {
    const auto &planned=stage(id);auto &outputs=stages_.at(id);
    require(outputs.tasks.size()==planned.tasks.size(),"incomplete stage");
    const Materialization *view=nullptr;
    if (!is_table_output(planned)) {
        std::vector<ResultManifest> manifests;
        for (const auto &task:planned.tasks) manifests.push_back(outputs.tasks.at(task.id).local);
        view=&materializations_.commit(id,manifests);
    }
    outputs.ready=true;return view;
}
bool OutputTracker::ready(uint32_t id) const {stage(id);return stages_.at(id).ready;}
const Materialization *OutputTracker::materialization(uint32_t id) const {
    require(ready(id),"stage not ready");return materializations_.ready(id);
}
std::vector<SelectedTaskOutput> OutputTracker::stage_outputs(uint32_t id) const {
    require(ready(id),"stage not ready");std::vector<SelectedTaskOutput> result;
    for (const auto &task:stage(id).tasks) result.push_back(stages_.at(id).tasks.at(task.id));
    return result;
}
std::optional<TrackedOutputBlock> OutputTracker::block(const ProducerPartition &ref,bool require_ready) const {
    require(!is_table_output(stage(ref.stage_id)),"table handoff is not an Exchange block");
    if (require_ready) require(ready(ref.stage_id),"stage not ready for binding");
    const auto *producer=selected(ref.stage_id,ref.task_id);
    if (!producer) return {};
    require(!producer->publication,"table handoff is not an Exchange block");
    const auto found=std::find_if(producer->local.outputs.begin(),producer->local.outputs.end(),
        [&](const auto &file){return file.port==ref.port && file.partition==ref.partition;});
    require(found!=producer->local.outputs.end(),"unknown output port/partition");
    const auto index=static_cast<size_t>(found-producer->local.outputs.begin());
    return TrackedOutputBlock{producer->local.identity,*found,producer->sources.at(index),producer->sha256.at(index),epoch_};
}
bool OutputTracker::invalidate(const TaskIdentity &id) {
    if (id.query_id!=query_) return false;
    const auto found=stages_.find(id.stage_id);if(found==stages_.end())return false;
    auto &outputs=found->second;const auto current=outputs.tasks.find(id.task_id);
    if(current==outputs.tasks.end() || !(current->second.local.identity==id))return false;
    require(epoch_!=std::numeric_limits<uint64_t>::max(),"epoch overflow");
    invalidated_.emplace(id.stage_id,id.task_id,id.attempt_id);
    materializations_.invalidate(id);outputs.ready=false;outputs.tasks.erase(current);++epoch_;return true;
}
std::vector<TaskIdentity> OutputTracker::outputs_on_worker(const Endpoint &endpoint,const std::string &incarnation) const {
    std::vector<TaskIdentity> result;
    for(const auto &s:stages_)for(const auto &entry:s.second.tasks) {
        const auto &value=entry.second;
        if(value.worker.endpoint.str()==endpoint.str() && value.worker.incarnation==incarnation)
            result.push_back(value.local.identity);
    }
    return result;
}
} // namespace cspark
