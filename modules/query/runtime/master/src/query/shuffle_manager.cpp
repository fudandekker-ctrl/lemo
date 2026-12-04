#include "lemo/master/shuffle_manager.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace lemo {
namespace {
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(std::string("shuffle: ") + message);
}
}
ShuffleManager::ShuffleManager(const ExecutionPlan &plan) {
    validate_plan(plan);
    register_layouts(plan);
}
ShuffleManager::ShuffleManager(std::shared_ptr<const ExecutionPlanSnapshot> plan) {
    require(bool(plan), "missing validated plan snapshot");
    register_layouts(plan->plan());
}
void ShuffleManager::register_layouts(const ExecutionPlan &plan) {
    for (const auto &stage : plan.stages) for (const auto &layout : stage.exchanges) {
        RegisteredExchange value{layout.id, stage.id, layout.port, layout.kind, layout.buckets, {}};
        for (const auto &task : stage.tasks) value.producers.insert(task.id);
        require(exchanges_.emplace(value.id, value).second, "duplicate Exchange identity");
        require(ports_.emplace(std::make_pair(value.stage,value.port),value.id).second,
            "multiple Exchanges for one output port");
    }
}
ShuffleManager::PlanAdoption ShuffleManager::prepare_adoption(const ExecutionPlan &plan,
    const std::vector<uint32_t> &revised, const std::vector<uint32_t> &retired) const {
    require_active();
    require(bool(identity_) && revision_ != std::numeric_limits<uint64_t>::max(), "layout revision exhausted or moved");
    const std::set<uint32_t> changed(revised.begin(),revised.end()), removed(retired.begin(),retired.end());
    require(changed.size()==revised.size() && removed.size()==retired.size(), "duplicate adoption Stage");
    for(auto id:changed)require(!removed.count(id),"adoption revises a retired Stage");
    PlanAdoption result(identity_,revision_);
    std::set<uint32_t> stages, exchanges;
    std::set<std::pair<uint32_t,uint32_t>> ports;
    for(const auto &stage:plan.stages) {
        require(stages.insert(stage.id).second && !removed.count(stage.id), "duplicate or retained retired Stage");
        for(const auto &layout:stage.exchanges) {
            require(exchanges.insert(layout.id).second && ports.insert({stage.id,layout.port}).second,
                "duplicate adopted Exchange or port");
            const auto prior=exchanges_.find(layout.id);
            const bool same=prior!=exchanges_.end() && prior->second.stage==stage.id &&
                prior->second.port==layout.port && prior->second.kind==layout.kind && prior->second.buckets==layout.buckets &&
                prior->second.producers.size()==stage.tasks.size() &&
                std::all_of(stage.tasks.begin(),stage.tasks.end(),[&](const auto &task) {
                    return prior->second.producers.count(task.id);
                });
            if(same)continue;
            require(changed.count(stage.id), "adoption changes an undeclared producer");
            if(prior!=exchanges_.end()) {
                require(changed.count(prior->second.stage) || removed.count(prior->second.stage),
                    "adoption replaces a retained Exchange identity");
                result.removed_.insert(layout.id);
            }
            RegisteredExchange value{layout.id,stage.id,layout.port,layout.kind,layout.buckets,{}};
            for(const auto &task:stage.tasks)require(value.producers.insert(task.id).second,"duplicate adopted producer Task");
            result.exchanges_.emplace(layout.id,std::move(value));
            result.ports_.emplace(std::make_pair(stage.id,layout.port),layout.id);
        }
    }
    for(auto id:changed)require(stages.count(id),"adopted Stage is missing");
    for(const auto &entry:exchanges_)if(!exchanges.count(entry.first)) {
        require(changed.count(entry.second.stage) || removed.count(entry.second.stage),
            "adoption removes a retained producer");
        result.removed_.insert(entry.first);
    }
    return result;
}
void ShuffleManager::adopt_plan(PlanAdoption adoption) {
    require_active();
    require(identity_ && adoption.owner_==identity_ && adoption.revision_==revision_,
        "layout adoption is stale or foreign");
    // Map nodes were allocated during preparation. Unchanged nodes and their
    // borrowed layout identities survive; only never-started registrations move.
    for(auto id:adoption.removed_) {
        const auto found=exchanges_.find(id);
        ports_.erase({found->second.stage,found->second.port});
        exchanges_.erase(found);
    }
    exchanges_.merge(adoption.exchanges_);
    ports_.merge(adoption.ports_);
    ++revision_;
}
void ShuffleManager::require_active() const { require(state_ == State::Active, "query Shuffle is retiring/released"); }
const RegisteredExchange &ShuffleManager::exchange(uint32_t id) const {
    require_active();
    const auto found = exchanges_.find(id);
    require(found != exchanges_.end(), "unknown Exchange");
    return found->second;
}
const RegisteredExchange *ShuffleManager::layout(uint32_t stage, uint32_t port) const {
    require_active();
    const auto found = ports_.find({stage,port});
    return found == ports_.end() ? nullptr : &exchange(found->second);
}
void ShuffleManager::retire() { if (state_ == State::Active) state_ = State::Retiring; }
void ShuffleManager::release() {
    if (state_ == State::Released) return;
    require(state_ == State::Retiring, "retire consumers before release");
    exchanges_.clear(); ports_.clear(); state_ = State::Released;
}
std::optional<TrackedOutputBlock> ShuffleBlockResolver::block(const ProducerPartition &ref) const {
    manager_.require_active();
    if (const auto *layout = manager_.layout(ref.stage_id,ref.port)) {
        require(layout->producers.count(ref.task_id), "unknown producing task");
        require(partitioned_exchange(layout->kind) ? ref.partition < layout->buckets : ref.partition == 0,
            "bucket outside Exchange layout");
    }
    return outputs_.block(ref);
}
} // namespace lemo
