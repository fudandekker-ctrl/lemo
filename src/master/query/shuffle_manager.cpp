#include "cspark/master/shuffle_manager.hpp"
#include <stdexcept>

namespace cspark {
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
std::vector<TrackedOutputBlock> ShuffleBlockResolver::range(uint32_t id,
    const std::vector<uint32_t> &producers, const std::vector<uint32_t> &buckets) const {
    const auto &layout = manager_.exchange(id);
    std::set<uint32_t> maps, reduces;
    for (auto producer : producers)
        require(layout.producers.count(producer) && maps.insert(producer).second, "unknown/duplicate producing task");
    for (auto bucket : buckets)
        require((partitioned_exchange(layout.kind) ? bucket < layout.buckets : bucket == 0) &&
            reduces.insert(bucket).second, "invalid/duplicate bucket");
    if (layout.kind == ExchangeKind::Broadcast)
        require(maps == layout.producers && reduces == std::set<uint32_t>{0}, "broadcast requires complete input");
    std::vector<TrackedOutputBlock> result;
    for (auto bucket : buckets) for (auto producer : producers) {
        auto value = block({layout.stage,producer,bucket,layout.port});
        require(value.has_value(), "selected block missing");
        result.push_back(std::move(*value));
    }
    return result;
}
} // namespace cspark
