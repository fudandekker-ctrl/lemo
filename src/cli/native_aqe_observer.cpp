#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/cli/native_shuffle_map_sizes.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include <algorithm>
#include <limits>
#include <map>
#include <set>
#include <stdexcept>
#include <tuple>

namespace lemo::native_aqe_detail {
namespace e = execution;
namespace aq = execution::adaptive;
namespace c = catalyst;
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
void add(uint64_t &sum, uint64_t value) {
    require(value <= std::numeric_limits<uint64_t>::max() - sum, "native AQE statistics overflow");
    sum += value;
}
// Pure native source issued here. The key authenticates the original Exchange
// but cannot retain, borrow or recover it. Statistics contain no AttributeMap.
class Submission final : public aq::ShuffleExchangeRuntime {
public:
    static std::shared_ptr<Submission> create(e::PlanningObjectIdentity key, int32_t mappers, int32_t reducers, int32_t shuffle) {
        auto value = std::shared_ptr<Submission>(new Submission(std::move(key), mappers, reducers, shuffle));
        value->issued_ = value;
        return value;
    }
    static bool is_issued(const std::shared_ptr<Submission> &value) noexcept {
        if (!value) return false;
        auto issued = value->issued_.lock();
        return issued.get() == value.get() && !issued.owner_before(value) && !value.owner_before(issued);
    }
    aq::NativeMaterializationSignal signal() const override { return signal_; }
    aq::NativeMaterializationSignal submit_shuffle_job(const ShufflePtr &exchange) override {
        check(exchange); return signal_;
    }
    void cancel_shuffle_job(const ShufflePtr &exchange, const std::string &) override {
        check(exchange);
        throw std::logic_error("independent native Shuffle cancellation unsupported; use query owner cancellation");
    }
    c::Statistics runtime_statistics(const ShufflePtr &exchange) const override {
        check(exchange);
        require(bool(statistics_), "native Shuffle statistics are not materialized");
        return c::Statistics(statistics_->first, statistics_->second, {}, true);
    }
    int32_t shuffle_id(const ShufflePtr &exchange) const override { check(exchange); return shuffle_id_; }
    int32_t num_mappers(const ShufflePtr &exchange) const override { check(exchange); return mappers_; }
    int32_t num_partitions(const ShufflePtr &exchange) const override { check(exchange); return reducers_; }
    std::vector<int64_t> map_sizes_for_reduce_id(const ShufflePtr &exchange, int32_t shuffle, int32_t reducer) const override {
        check(exchange);
        require(shuffle == shuffle_id_ && reducer >= 0 && reducer < reducers_, "foreign native Shuffle map-size request");
        return map_sizes_ ? map_sizes_->for_reducer(reducer) : std::vector<int64_t>(mappers_, -1);
    }
    void invalidate_map_sizes() { map_sizes_.reset(); } // Revoke derived statistics only, never outputs.
    void statistics(c::BigInt bytes, c::BigInt rows, NativeShuffleMapSizes map_sizes) {
        require(!statistics_, "native Shuffle statistics already settled");
        statistics_.emplace(std::move(bytes), std::move(rows));
        map_sizes_.emplace(std::move(map_sizes));
    }
private:
    explicit Submission(e::PlanningObjectIdentity key, int32_t mappers, int32_t reducers, int32_t shuffle)
        : key_(std::move(key)), signal_(aq::NativeMaterializationSignal::create()), mappers_(mappers), reducers_(reducers), shuffle_id_(shuffle) {}
    void check(const ShufflePtr &exchange) const {
        require(e::CurrentAccess::get().matches_identity(key_, exchange), "foreign native Shuffle runtime");
    }
    const e::PlanningObjectIdentity key_;
    const aq::NativeMaterializationSignal signal_;
    const int32_t mappers_, reducers_, shuffle_id_;
    std::optional<NativeShuffleMapSizes> map_sizes_;
    std::weak_ptr<Submission> issued_;
    std::optional<std::pair<c::BigInt, c::BigInt>> statistics_;
};
} // namespace lemo::native_aqe_detail
namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<native_aqe_detail::Submission>> {
    static std::shared_ptr<native_aqe_detail::Submission> prepare(std::shared_ptr<native_aqe_detail::Submission> value) { return value; }
    static void validate(const std::shared_ptr<native_aqe_detail::Submission> &value) {
        if (!native_aqe_detail::Submission::is_issued(value))
            throw std::invalid_argument("foreign native Shuffle submission source");
    }
};
} // namespace lemo::catalyst
namespace lemo::native_aqe_detail {
using Binding = NativeShuffleQueryStageBinding;
using StoredBinding = std::tuple<cppgc::Member<const e::exchange::ShuffleExchangeLike>,
    int32_t, uint32_t, uint32_t, uint32_t, uint32_t>;
class Factory final : public e::PlanningHeapObject {
    using GCArgs = std::tuple<std::vector<StoredBinding>>;
    struct Prepared { GCArgs args; };
    friend struct c::NodeFactory<Factory>;
    static Prepared prepare(e::PlanningOwnerAccess &access, const std::vector<Binding> &bindings) {
        require(!bindings.empty(), "native AQE empty actual Exchange mapping");
        std::set<uint32_t> ids;
        std::set<std::pair<uint32_t, uint32_t>> ports;
        std::vector<StoredBinding> stored;
        stored.reserve(bindings.size());
        for (const auto &binding : bindings) {
            require(binding.exchange && binding.shuffle_id >= 0 && binding.buckets > 1 &&
                binding.exchange->output_partitioning() &&
                binding.exchange->output_partitioning()->num_partitions() == int64_t(binding.buckets) &&
                ids.insert(binding.exchange_id).second && ports.emplace(binding.producer_stage, binding.output_port).second,
                "native AQE invalid actual Exchange mapping");
            stored.emplace_back(access.member(binding.exchange), binding.shuffle_id, binding.exchange_id,
                binding.producer_stage, binding.output_port, binding.buckets);
        }
        return {{std::move(stored)}};
    }
public:
    Factory(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
    std::vector<Binding> bindings() const {
        auto access = e::CurrentAccess::get();
        std::vector<Binding> result;
        for (const auto &value : fields_.get<0>())
            result.push_back({access.local(std::get<0>(value)), std::get<1>(value), std::get<2>(value),
                std::get<3>(value), std::get<4>(value), std::get<5>(value)});
        return result;
    }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<std::vector<StoredBinding>> fields_;
};
struct Generation {
    std::shared_ptr<Submission> submission;
    aq::MaterializationProducerGuard producer;
    std::shared_ptr<const Materialization> source;
    uint64_t generation = 0;
    bool invalidated = false;
};
// External controller state. All mutation is serialized by the same owner.
// Its producer roots are never stored in a managed object or native runtime.
struct Runtime {
    std::shared_ptr<const ExecutionPlanSnapshot> definition;
    std::map<uint32_t, Generation> entries;
    bool closed = false;
    bool close_failed = false;
};
class ObserverState final : public e::PlanningHeapObject {
    using StageMember = cppgc::Member<const aq::ShuffleQueryStageExec>;
    using StageStorage = std::map<uint32_t, StageMember>;
    using GCArgs = std::tuple<cppgc::Member<const Factory>, StageStorage,
        cppgc::Member<const aq::QueryStageIdGenerator>>;
    struct Prepared { GCArgs args; };
    friend struct c::NodeFactory<ObserverState>;
    static Prepared prepare(e::PlanningOwnerAccess &access, e::PlanningBorrow<const Factory> factory,
            aq::QueryStageIdGenerator::Ptr ids = {}) {
        if (!ids) ids = c::NodeFactory<aq::QueryStageIdGenerator>::make(access);
        return {{access.member(factory), StageStorage{}, access.member(ids)}};
    }
public:
    ObserverState(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor); fields_.Trace(visitor);
    }
    void initialize(Runtime &runtime) const {
        require(bool(runtime.definition), "native AQE missing query definition");
        for (const auto &binding : bindings()) {
            const auto &stages = runtime.definition->plan().stages;
            const auto source = std::find_if(stages.begin(), stages.end(), [&](const auto &s) { return s.id == binding.producer_stage; });
            require(source != stages.end(), "native AQE producer Stage missing");
            const auto exchange = std::find_if(source->exchanges.begin(), source->exchanges.end(),
                [&](const auto &x) { return x.id == binding.exchange_id; });
            require(exchange != source->exchanges.end() && exchange->port == binding.output_port &&
                exchange->buckets == binding.buckets && exchange->kind == ExchangeKind::Hash,
                "native AQE actual Exchange mapping differs from query definition");
            fresh(runtime, binding);
        }
    }
    void completed(Runtime &runtime, uint32_t stage, std::shared_ptr<const Materialization> source) const {
        require(!runtime.closed, "native AQE completion after query close");
        require(source && source->statistics.stage_id == stage && source->statistics.query_id == runtime.definition->query(),
            "native AQE foreign completion");
        for (const auto &binding : bindings()) if (binding.producer_stage == stage) observe(runtime, binding, source);
    }
    void invalidated(Runtime &runtime, const TaskIdentity &identity) const {
        require(!runtime.closed && identity.query_id == runtime.definition->query(), "native AQE foreign invalidation");
        for (auto &entry : runtime.entries) {
            auto &value = entry.second;
            if (value.source && std::find(value.source->statistics.selected.begin(), value.source->statistics.selected.end(), identity)
                    != value.source->statistics.selected.end()) {
                value.invalidated = true;
                value.submission->invalidate_map_sizes();
            }
        }
    }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(Runtime &runtime,
            std::shared_ptr<const Materialization> current, uint32_t port) const {
        require(!runtime.closed, "native AQE statistics after query close");
        if (!current) return {};
        for (const auto &binding : bindings()) if (binding.producer_stage == current->statistics.stage_id && binding.output_port == port) {
            observe(runtime, binding, current);
            const auto &value = runtime.entries.at(binding.exchange_id);
            require(!value.invalidated && value.source == current && value.generation == current->generation,
                "native AQE stale materialization view");
            auto stats = stage(binding.exchange_id)->map_stats();
            require(stats && stats->shuffle_id() == binding.shuffle_id && stats->bytes_by_partition_id().size() == binding.buckets,
                "native AQE invalid typed MapStats");
            return AdaptiveShuffleStatistics{std::move(current), port,
                std::make_shared<const std::vector<uint64_t>>(stats->bytes_by_partition_id())};
        }
        return {};
    }
    void close(Runtime &runtime, std::exception_ptr error) const {
        if (runtime.closed) return;
        try {
            auto access = e::CurrentAccess::get();
            c::PlanningFailure::Ptr failure;
            c::PlanningFailureHandle handle;
            for (auto &entry : runtime.entries) {
                auto current = stage(entry.first);
                if (!current->outcome()->ready()) {
                    if (error) {
                        if (!failure) {
                            failure = capture_native_materialization_failure(access, error);
                            handle = c::PlanningFailure::export_handle(access, failure);
                        }
                        entry.second.producer.failure(handle);
                    } else {
                        // The source prepared this exact close record before any
                        // external handle escaped. No finalizer invents an error.
                        entry.second.producer.close();
                    }
                    aq::ShuffleQueryStageCompletion::failure(*current, current->outcome()->failure());
                }
                entry.second.submission->invalidate_map_sizes();
                entry.second.source.reset();
            }
            runtime.closed = true;
            runtime.definition.reset();
        } catch (...) {
            // An unrepresentable error or OOM cannot be replaced by the
            // prepared close record when the external controller is destroyed.
            runtime.close_failed = true;
            throw;
        }
    }

private:
    std::vector<Binding> bindings() const { return e::CurrentAccess::get().local(fields_.get<0>())->bindings(); }
    e::PlanningBorrow<const aq::ShuffleQueryStageExec> stage(uint32_t id) const {
        return e::CurrentAccess::get().local(fields_.get<1>().at(id));
    }
    void fresh(Runtime &runtime, const Binding &binding) const {
        auto access = e::CurrentAccess::get();
        const auto next_stage = access.local(fields_.get<2>())->next_id();
        Generation value;
        const auto &stages = runtime.definition->plan().stages;
        const auto source = std::find_if(stages.begin(), stages.end(), [&](const auto &s) { return s.id == binding.producer_stage; });
        require(source != stages.end() && source->tasks.size() <= size_t(INT32_MAX) && binding.buckets <= uint32_t(INT32_MAX),
            "native AQE Shuffle counts exceed the actual source Int domain");
        // The original immutable producer layout owns the map count. Attempts,
        // selected manifests and recovery generations never redefine it.
        value.submission = Submission::create(access.identity_key(binding.exchange),
            static_cast<int32_t>(source->tasks.size()), static_cast<int32_t>(binding.buckets), binding.shuffle_id);
        c::PlanningFailure::Ptr closed;
        try { throw std::runtime_error("native AQE query closed before Shuffle completion"); }
        catch (...) { closed = c::PlanningFailure::capture_current(access); }
        auto outcome = aq::MaterializationOutcome::from_signal(access, value.submission->signal(), closed);
        value.producer = aq::MaterializationProducerGuard::create(access, outcome);
        auto current = c::NodeFactory<aq::ShuffleQueryStageExec>::make(access, next_stage, binding.exchange,
            binding.exchange->canonicalized(), aq::NativeShuffleRuntime::make(c::qualify_native(value.submission)), outcome);
        (void)current->materialize();
        if (auto old = runtime.entries.find(binding.exchange_id); old != runtime.entries.end()) old->second.submission->invalidate_map_sizes();
        fields_.get<1>()[binding.exchange_id] = access.member(current);
        runtime.entries.insert_or_assign(binding.exchange_id, std::move(value));
    }
    void authenticate(const Runtime &runtime, const Binding &binding, const Materialization &source) const {
        const auto &stats = source.statistics;
        require(source.generation > 0 && stats.query_id == runtime.definition->query() &&
            stats.plan_sha256 == runtime.definition->sha256() && stats.stage_id == binding.producer_stage,
            "native AQE source differs from query definition");
        const auto &stages = runtime.definition->plan().stages;
        const auto stage = std::find_if(stages.begin(), stages.end(), [&](const auto &s) { return s.id == binding.producer_stage; });
        require(stage != stages.end() && stats.selected.size() == stage->tasks.size() &&
            source.blocks.producers.size() == stats.selected.size(), "native AQE incomplete selected source");
        std::set<uint32_t> tasks;
        std::map<std::pair<uint32_t,uint32_t>, PartitionStatistics> computed;
        std::vector<TaskIdentity> selected;
        for (const auto &manifest : source.blocks.producers) {
            require(bool(manifest), "native AQE null selected manifest");
            const auto &id = manifest->identity;
            const auto task = runtime.definition->find_task(binding.producer_stage, id.task_id);
            require(id.query_id == stats.query_id && id.stage_id == stats.stage_id && task &&
                tasks.insert(id.task_id).second, "native AQE selected source identity differs");
            const auto layout = runtime.definition->task_base(id.stage_id, task->native_variant)->bind(*task, id, "/validate");
            if (const auto *empty = source.blocks.empty_buckets(id.task_id)) {
                empty->validate_layout(layout, *manifest);
                for (const auto &port : empty->ports()) for (uint32_t bucket=0; bucket<port.second.buckets; ++bucket)
                    computed.try_emplace({port.first, bucket});
            } else validate_result_layout(layout, *manifest);
            for (const auto &file : manifest->outputs) {
                auto &sum = computed[{file.port, file.partition}]; add(sum.rows, file.rows); add(sum.stored_bytes, file.bytes);
            }
            selected.push_back(id);
        }
        std::sort(selected.begin(), selected.end(), [](const auto &a, const auto &b) { return a.task_id < b.task_id; });
        require(selected == stats.selected && computed.size() == stats.port_partitions.size(), "native AQE source summary differs");
        for (const auto &entry : computed) {
            const auto found = stats.port_partitions.find(entry.first);
            require(found != stats.port_partitions.end() && found->second.rows == entry.second.rows &&
                found->second.stored_bytes == entry.second.stored_bytes, "native AQE source summary differs");
        }
        for (uint32_t bucket=0; bucket<binding.buckets; ++bucket)
            require(computed.count({binding.output_port, bucket}) == 1, "native AQE missing Shuffle bucket");
    }
    void observe(Runtime &runtime, const Binding &binding, const std::shared_ptr<const Materialization> &source) const {
        authenticate(runtime, binding, *source);
        auto &old = runtime.entries.at(binding.exchange_id);
        if (old.source == source) {
            require(!old.invalidated, "native AQE invalidated generation"); return;
        }
        require(source->generation > old.generation, "native AQE stale or foreign generation snapshot");
        if (old.generation != 0) fresh(runtime, binding);
        auto &value = runtime.entries.at(binding.exchange_id);
        std::vector<uint64_t> bytes;
        c::BigInt total_bytes = 0, rows = 0;
        for (uint32_t bucket = 0; bucket < binding.buckets; ++bucket) {
            const auto &part = source->statistics.port_partitions.at({binding.output_port, bucket});
            bytes.push_back(part.stored_bytes); total_bytes += part.stored_bytes; rows += part.rows;
        }
        auto stats = aq::NativeMaterializationMapStats::create(binding.shuffle_id, std::move(bytes));
        const auto &definitions = runtime.definition->plan().stages;
        const auto producer = std::find_if(definitions.begin(), definitions.end(), [&](const auto &s) { return s.id == binding.producer_stage; });
        require(producer != definitions.end(), "native Shuffle producer layout disappeared");
        std::vector<uint32_t> map_tasks;
        for (const auto &task : producer->tasks) map_tasks.push_back(task.id);
        auto map_sizes = NativeShuffleMapSizes::create(*source, map_tasks, binding.output_port, static_cast<int32_t>(binding.buckets));
        value.submission->statistics(std::move(total_bytes), std::move(rows), std::move(map_sizes));
        value.producer.success(aq::NativeMaterializationResult::from(c::qualify_native(stats)));
        aq::ShuffleQueryStageCompletion::success(*stage(binding.exchange_id), stats);
        value.source = source; value.generation = source->generation;
    }
    mutable c::PlanningFields<cppgc::Member<const Factory>, StageStorage,
        cppgc::Member<const aq::QueryStageIdGenerator>> fields_;
};
struct FactoryEnvelope {
    e::PlanningDispatcher owner;
    e::PlanningRoot<const Factory> root;
};
struct ObserverEnvelope {
    e::PlanningDispatcher owner;
    e::PlanningRoot<const ObserverState> root;
    Runtime runtime;
    ~ObserverEnvelope() noexcept {
        if (!root) return;
        if (runtime.close_failed) std::terminate();
        try {
            owner.invoke([&](e::PlanningOwnerAccess &access) { access.borrow(root)->close(runtime, {}); });
            // Settle every admitted source before the managed State root leaves.
            runtime.entries.clear();
            root = {};
        } catch (...) { std::terminate(); }
    }
};
class OwnerObserver final : public AdaptiveMaterializationObserver {
public:
    explicit OwnerObserver(std::shared_ptr<ObserverEnvelope> value) : envelope_(std::move(value)) {}
    void completed(uint32_t stage, std::shared_ptr<const Materialization> source) override {
        envelope_->owner.invoke([&](e::PlanningOwnerAccess &access) {
            access.borrow(envelope_->root)->completed(envelope_->runtime, stage, std::move(source));
        });
    }
    void invalidated(const TaskIdentity &identity, const std::string &) override {
        envelope_->owner.invoke([&](e::PlanningOwnerAccess &access) {
            access.borrow(envelope_->root)->invalidated(envelope_->runtime, identity);
        });
    }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(std::shared_ptr<const Materialization> current, uint32_t port) override {
        std::optional<AdaptiveShuffleStatistics> result;
        envelope_->owner.invoke([&](e::PlanningOwnerAccess &access) {
            result = access.borrow(envelope_->root)->shuffle_statistics(envelope_->runtime, std::move(current), port);
        });
        return result;
    }
    void close(std::exception_ptr error) override {
        envelope_->owner.invoke([&](e::PlanningOwnerAccess &access) {
            access.borrow(envelope_->root)->close(envelope_->runtime, error);
        });
    }
private:
    const std::shared_ptr<ObserverEnvelope> envelope_;
};
} // namespace lemo::native_aqe_detail
namespace lemo {
struct NativeAQEControllerContext::Impl {
    execution::PlanningRoot<const execution::adaptive::QueryStageIdGenerator> ids;
    std::shared_ptr<const ExecutionPlanValidation> definition;
};
std::shared_ptr<const NativeAQEControllerContext> NativeAQEControllerContext::create(
        execution::PlanningOwnerAccess &access, std::shared_ptr<const ExecutionPlanValidation> definition) {
    if (!definition) throw std::invalid_argument("native controller requires its original lowering proof");
    auto state = std::make_shared<Impl>();
    state->ids = access.export_root(catalyst::NodeFactory<execution::adaptive::QueryStageIdGenerator>::make(access));
    state->definition = std::move(definition);
    return std::shared_ptr<const NativeAQEControllerContext>(new NativeAQEControllerContext(std::move(state)));
}
int32_t NativeAQEControllerContext::next_id(execution::PlanningOwnerAccess &access) const {
    return access.borrow(impl_->ids)->next_id();
}
execution::adaptive::QueryStageIdGenerator::Ptr NativeAQEControllerContext::ids(
        execution::PlanningOwnerAccess &access, const ExecutionPlanSnapshot &definition) const {
    if (!execution_plan_matches_validation(definition.plan(), impl_->definition))
        throw std::invalid_argument("native controller belongs to a different lowered definition");
    return access.borrow(impl_->ids); // Also verifies the actual planning heap.
}
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(std::vector<NativeShuffleQueryStageBinding> bindings) {
    return make_native_shuffle_query_stage_observer(std::move(bindings), execution::CurrentAccess::get().dispatcher());
}
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
        std::vector<NativeShuffleQueryStageBinding> bindings, execution::PlanningDispatcher owner) {
    using namespace native_aqe_detail;
    require(bool(owner), "native AQE requires planning owner");
    owner.assert_owner_thread();
    auto access = execution::CurrentAccess::get();
    auto envelope = std::make_shared<FactoryEnvelope>();
    envelope->owner = std::move(owner);
    envelope->root = access.export_root(catalyst::NodeFactory<Factory>::make(access, bindings));
    return [envelope](std::shared_ptr<const ExecutionPlanSnapshot> definition,
            std::shared_ptr<const AdaptiveControllerContext> controller) {
        auto observer = std::make_shared<ObserverEnvelope>();
        observer->owner = envelope->owner;
        observer->runtime.definition = std::move(definition);
        observer->owner.invoke([&](execution::PlanningOwnerAccess &local) {
            execution::adaptive::QueryStageIdGenerator::Ptr ids;
            if (controller) {
                const auto native = std::dynamic_pointer_cast<const NativeAQEControllerContext>(controller);
                require(bool(native), "foreign native AQE controller role");
                require(bool(observer->runtime.definition), "native AQE missing query definition");
                ids = native->ids(local, *observer->runtime.definition);
            }
            // Standalone executions without a Result factory retain the original
            // per-observer controller. A supplied controller is never replaced.
            auto state = catalyst::NodeFactory<ObserverState>::make(local, local.borrow(envelope->root), ids);
            observer->root = local.export_root(state);
            state->initialize(observer->runtime);
        });
        return std::make_unique<OwnerObserver>(std::move(observer));
    };
}
} // namespace lemo
