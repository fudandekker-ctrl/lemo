#include "internal.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/cli/planning_request_context.hpp"

namespace lemo::native_aqe_detail {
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
            if (!stats) {
                require(value.submission->num_mappers(binding.exchange) == 0 && current->statistics.selected.empty(),
                    "native AQE nonempty Shuffle has no MapStats");
                // The numeric native-policy adapter needs the declared bucket
                // domain. This DTO does not publish synthetic source MapStats.
                return AdaptiveShuffleStatistics{std::move(current),port,
                    std::make_shared<const std::vector<uint64_t>>(binding.buckets,0)};
            }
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
        authenticate_source(*runtime.definition, binding, source);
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
        auto stats = selected_shuffle_statistics(binding,*source);
        const auto &definitions = runtime.definition->plan().stages;
        const auto producer = std::find_if(definitions.begin(), definitions.end(), [&](const auto &s) { return s.id == binding.producer_stage; });
        require(producer != definitions.end(), "native Shuffle producer layout disappeared");
        std::vector<uint32_t> map_tasks;
        for (const auto &task : producer->tasks) map_tasks.push_back(task.id);
        auto map_sizes = NativeShuffleMapSizes::create(*source, map_tasks, binding.output_port, static_cast<int32_t>(binding.buckets));
        value.submission->statistics(std::move(stats.bytes), std::move(stats.rows), std::move(map_sizes));
        value.producer.success(aq::NativeMaterializationResult::from(c::qualify_native(stats.map_stats)));
        aq::ShuffleQueryStageCompletion::success(*stage(binding.exchange_id), stats.map_stats);
        value.source = source; value.generation = source->generation;
    }
    mutable c::PlanningFields<cppgc::Member<const Factory>, StageStorage,
        cppgc::Member<const aq::QueryStageIdGenerator>> fields_;
};
struct FactoryEnvelope {
    e::PlanningDispatcher owner;
    e::PlanningRoot<const Factory> root;
    std::optional<util::ThreadContext::Snapshot> thread_context;
};
struct ObserverEnvelope {
    e::PlanningDispatcher owner;
    e::PlanningRoot<const ObserverState> root;
    Runtime runtime;
    std::optional<util::ThreadContext::Snapshot> thread_context;
    template<class F>
    void invoke_with_context(F &&callback) {
        owner.invoke([&](e::PlanningOwnerAccess &access) {
            if (thread_context) {
                auto scope = util::ThreadContext::bind_captured(*thread_context);
                callback(access);
            } else {
                callback(access);
            }
        });
    }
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
template<class F>
void with_request(const std::optional<PlanningRequestContext> &request, F &&action) {
    if (request) {
        auto scope = request->activate_captured();
        action();
    } else {
        action();
    }
}
class OwnerObserver final : public AdaptiveMaterializationObserver {
public:
    OwnerObserver(std::shared_ptr<ObserverEnvelope> value, std::optional<PlanningRequestContext> request)
        : envelope_(std::move(value)), request_(std::move(request)) {}
    void completed(uint32_t stage, std::shared_ptr<const Materialization> source) override {
        turn([&](e::PlanningOwnerAccess &access) {
            access.borrow(envelope_->root)->completed(envelope_->runtime, stage, std::move(source));
        });
    }
    void invalidated(const TaskIdentity &identity, const std::string &) override {
        turn([&](e::PlanningOwnerAccess &access) {
            access.borrow(envelope_->root)->invalidated(envelope_->runtime, identity);
        });
    }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(std::shared_ptr<const Materialization> current, uint32_t port) override {
        std::optional<AdaptiveShuffleStatistics> result;
        turn([&](e::PlanningOwnerAccess &access) {
            result = access.borrow(envelope_->root)->shuffle_statistics(envelope_->runtime, std::move(current), port);
        });
        return result;
    }
    void close(std::exception_ptr error) override {
        turn([&](e::PlanningOwnerAccess &access) {
            access.borrow(envelope_->root)->close(envelope_->runtime, error);
        });
    }
private:
    template<class F>
    void turn(F &&action) {
        envelope_->invoke_with_context([&](e::PlanningOwnerAccess &access) {
            with_request(request_, [&] { action(access); });
        });
    }
    const std::shared_ptr<ObserverEnvelope> envelope_;
    const std::optional<PlanningRequestContext> request_;
};
} // namespace lemo::native_aqe_detail
namespace lemo {
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(std::vector<NativeShuffleQueryStageBinding> bindings) {
    return make_native_shuffle_query_stage_observer(std::move(bindings), execution::CurrentAccess::get().dispatcher());
}
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
        std::vector<NativeShuffleQueryStageBinding> bindings, execution::PlanningDispatcher owner) {
    return make_native_shuffle_query_stage_observer(std::move(bindings), std::move(owner), nullptr);
}
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
        std::vector<NativeShuffleQueryStageBinding> bindings, execution::PlanningDispatcher owner,
        const PlanningRequestContext *request) {
    using namespace native_aqe_detail;
    require(bool(owner), "native AQE requires planning owner");
    owner.assert_owner_thread();
    auto access = execution::CurrentAccess::get();
    auto envelope = std::make_shared<FactoryEnvelope>();
    envelope->owner = std::move(owner);
    // Like Spark 4.0.1 SQLExecution.withThreadLocalCaptured, capture at
    // submission. A later coordinator callback may run outside the request.
    if (util::ThreadContext::is_bound()) envelope->thread_context.emplace(util::ThreadContext::capture());
    envelope->root = access.export_root(catalyst::NodeFactory<Factory>::make(access, bindings));
    const auto captured = request ? std::optional<PlanningRequestContext>(*request) : std::nullopt;
    return [envelope, captured](std::shared_ptr<const ExecutionPlanSnapshot> definition,
            std::shared_ptr<const AdaptiveControllerContext> controller) {
        auto observer = std::make_shared<ObserverEnvelope>();
        observer->owner = envelope->owner;
        if (!captured && envelope->thread_context) observer->thread_context.emplace(*envelope->thread_context);
        observer->runtime.definition = std::move(definition);
        observer->invoke_with_context([&](execution::PlanningOwnerAccess &local) {
            with_request(captured, [&] {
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
        });
        return std::make_unique<OwnerObserver>(std::move(observer), captured);
    };
}
} // namespace lemo
