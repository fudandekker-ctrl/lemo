#include "cspark/cli/native_aqe_observer.hpp"
#include "cspark/execution/adaptive/query_stage_exec.hpp"
#include "cspark/execution/planning_heap.hpp"
#include <algorithm>
#include <limits>
#include <set>
#include <stdexcept>

namespace cspark {
namespace {
namespace aq = execution::adaptive;
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
void add(uint64_t &sum, uint64_t value) {
    require(value <= std::numeric_limits<uint64_t>::max() - sum, "native AQE statistics overflow");
    sum += value;
}
// Submission observes the existing DAG's Shuffle job; it never starts another
// map job. This state has no reference to its Stage, Host or Coordinator.
class Submission final : public aq::ShuffleExchangeRuntime {
public:
    explicit Submission(ShufflePtr exchange) : exchange_(std::move(exchange)), future_(promise_.get_future().share()) {}
    aq::QueryStageExec::MaterializationFuture submit_shuffle_job(const ShufflePtr &exchange) override {
        check(exchange); return future_;
    }
    void cancel_shuffle_job(const ShufflePtr &exchange, const std::string &) override {
        check(exchange);
        throw std::logic_error("independent native Shuffle cancellation unsupported; use query owner cancellation");
    }
    catalyst::Statistics runtime_statistics(const ShufflePtr &exchange) const override {
        check(exchange); require(bool(statistics_), "native Shuffle statistics are not materialized"); return *statistics_;
    }
    void success(MapStatsPtr stats, catalyst::Statistics statistics) {
        require(!settled_, "native Shuffle promise already settled");
        statistics_ = std::move(statistics); promise_.set_value(std::any(std::move(stats))); settled_ = true;
    }
    bool failure(std::exception_ptr error) {
        if (settled_) return false;
        promise_.set_exception(error); settled_ = true; return true;
    }
private:
    void check(const ShufflePtr &exchange) const { require(exchange == exchange_, "foreign native Shuffle runtime"); }
    const ShufflePtr exchange_;
    std::promise<std::any> promise_;
    const aq::QueryStageExec::MaterializationFuture future_;
    bool settled_ = false;
    std::optional<catalyst::Statistics> statistics_;
};
struct Generation {
    std::shared_ptr<Submission> submission;
    std::shared_ptr<aq::ShuffleQueryStageExec> stage;
    std::shared_ptr<const Materialization> source;
    uint64_t generation = 0;
    bool invalidated = false;
};
class Observer final : public AdaptiveMaterializationObserver {
public:
    Observer(std::shared_ptr<const std::vector<NativeShuffleQueryStageBinding>> bindings,
        std::shared_ptr<const ExecutionPlanSnapshot> definition)
        : bindings_(std::move(bindings)), definition_(std::move(definition)) {
        require(bool(definition_), "native AQE missing query definition");
        for (const auto &binding : *bindings_) {
            const auto &stages = definition_->plan().stages;
            const auto source = std::find_if(stages.begin(), stages.end(), [&](const auto &s) { return s.id == binding.producer_stage; });
            require(source != stages.end(), "native AQE producer Stage missing");
            const auto exchange = std::find_if(source->exchanges.begin(), source->exchanges.end(),
                [&](const auto &e) { return e.id == binding.exchange_id; });
            require(exchange != source->exchanges.end() && exchange->port == binding.output_port &&
                exchange->buckets == binding.buckets && exchange->kind == ExchangeKind::Hash,
                "native AQE actual Exchange mapping differs from query definition");
            entries_.emplace(binding.exchange_id, fresh(binding));
        }
    }
    ~Observer() override { try { close({}); } catch (...) {} }
    void completed(uint32_t stage, std::shared_ptr<const Materialization> source) override {
        require(!closed_, "native AQE completion after query close");
        require(source && source->statistics.stage_id == stage && source->statistics.query_id == definition_->query(),
            "native AQE foreign completion");
        for (const auto &binding : *bindings_) if (binding.producer_stage == stage) observe(binding, source);
    }
    void invalidated(const TaskIdentity &identity, const std::string &) override {
        require(!closed_ && identity.query_id == definition_->query(), "native AQE foreign invalidation");
        for (auto &entry : entries_) {
            auto &value = entry.second;
            if (value.source && std::find(value.source->statistics.selected.begin(),
                    value.source->statistics.selected.end(), identity) != value.source->statistics.selected.end())
                value.invalidated = true;
        }
    }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(
        std::shared_ptr<const Materialization> current, uint32_t port) override {
        require(!closed_, "native AQE statistics after query close");
        if (!current) return {};
        for (const auto &binding : *bindings_) if (binding.producer_stage == current->statistics.stage_id && binding.output_port == port) {
            // Notifications are not the validity ledger. Re-authenticate the
            // current snapshot from OutputTracker on every candidate turn.
            observe(binding, current);
            const auto &value = entries_.at(binding.exchange_id);
            require(!value.invalidated && value.source == current && value.generation == current->generation,
                "native AQE stale materialization view");
            const auto stats = value.stage->map_stats();
            require(stats && stats->shuffle_id() == binding.shuffle_id &&
                stats->bytes_by_partition_id().size() == binding.buckets, "native AQE invalid typed MapStats");
            return AdaptiveShuffleStatistics{std::move(current), port,
                std::shared_ptr<const std::vector<uint64_t>>(stats, &stats->bytes_by_partition_id())};
        }
        return {};
    }
    void close(std::exception_ptr error) override {
        if (closed_) return;
        closed_ = true;
        if (!error) error = std::make_exception_ptr(std::runtime_error("native AQE query closed before Shuffle completion"));
        // No scheduler, cancellation, IO or callback is invoked by close.
        for (auto &entry : entries_) {
            auto &value = entry.second;
            if (value.submission->failure(error)) aq::ShuffleQueryStageCompletion::failure(*value.stage, error);
            value.source.reset();
        }
        definition_.reset();
    }
private:
    Generation fresh(const NativeShuffleQueryStageBinding &binding) {
        require(next_stage_ < std::numeric_limits<int32_t>::max(), "native AQE query Stage id overflow");
        Generation result;
        result.submission = std::make_shared<Submission>(binding.exchange);
        result.stage = std::make_shared<aq::ShuffleQueryStageExec>(next_stage_++, binding.exchange,
            binding.exchange->canonicalized(), result.submission);
        (void)result.stage->materialize(); // arm only; original DAG owns map execution
        return result;
    }
    void authenticate(const NativeShuffleQueryStageBinding &binding, const Materialization &source) const {
        const auto &stats = source.statistics;
        require(source.generation > 0 && stats.query_id == definition_->query() &&
            stats.plan_sha256 == definition_->sha256() && stats.stage_id == binding.producer_stage,
            "native AQE source differs from query definition");
        const auto &stages = definition_->plan().stages;
        const auto stage = std::find_if(stages.begin(), stages.end(), [&](const auto &s) { return s.id == binding.producer_stage; });
        require(stage != stages.end() && stats.selected.size() == stage->tasks.size() &&
            source.blocks.producers.size() == stats.selected.size(), "native AQE incomplete selected source");
        std::set<uint32_t> tasks;
        std::map<std::pair<uint32_t,uint32_t>, PartitionStatistics> computed;
        std::vector<TaskIdentity> selected;
        for (const auto &manifest : source.blocks.producers) {
            require(bool(manifest), "native AQE null selected manifest");
            const auto &id = manifest->identity;
            const auto task = definition_->find_task(binding.producer_stage, id.task_id);
            require(id.query_id == stats.query_id && id.stage_id == stats.stage_id && task &&
                tasks.insert(id.task_id).second, "native AQE selected source identity differs");
            const auto layout = definition_->task_base(id.stage_id, task->native_variant)->bind(*task, id, "/validate");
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
    void observe(const NativeShuffleQueryStageBinding &binding, const std::shared_ptr<const Materialization> &source) {
        authenticate(binding, *source);
        auto &value = entries_.at(binding.exchange_id);
        if (value.source == source) {
            require(!value.invalidated, "native AQE invalidated generation"); return; // exact duplicate is idempotent
        }
        require(source->generation > value.generation, "native AQE stale or foreign generation snapshot");
        if (value.generation != 0) value = fresh(binding); // never write an old promise twice
        std::vector<uint64_t> bytes;
        catalyst::BigInt total_bytes = 0, rows = 0;
        for (uint32_t bucket=0; bucket<binding.buckets; ++bucket) {
            const auto &part = source->statistics.port_partitions.at({binding.output_port, bucket});
            bytes.push_back(part.stored_bytes); total_bytes += part.stored_bytes; rows += part.rows;
        }
        // Rows are Shuffle Partial outputs, never the original Scan row count.
        auto stats = std::make_shared<const MapOutputStatistics>(binding.shuffle_id, std::move(bytes));
        value.submission->success(stats, catalyst::Statistics(total_bytes, rows, {}, true));
        aq::ShuffleQueryStageCompletion::success(*value.stage, stats);
        value.source = source; value.generation = source->generation;
    }
    const std::shared_ptr<const std::vector<NativeShuffleQueryStageBinding>> bindings_;
    std::shared_ptr<const ExecutionPlanSnapshot> definition_;
    std::map<uint32_t,Generation> entries_;
    int32_t next_stage_ = 0;
    bool closed_ = false;
};
// Legacy PP storage remains native owner-private state, not a managed GC
// wrapper. Its native lease fences heap close until all factory/observer tokens
// release and the complete registry has been destroyed on that exact owner.
struct OwnerEntries {
    uint64_t next = 0;
    std::map<uint64_t, std::vector<NativeShuffleQueryStageBinding>> factories;
    std::map<uint64_t, std::unique_ptr<AdaptiveMaterializationObserver>> observers;
    uint64_t allocate() {
        if (next == std::numeric_limits<uint64_t>::max())
            throw std::overflow_error("native AQE owner token capacity exceeded");
        return ++next;
    }
};
struct RegistryLease final {
    execution::PlanningDispatcher owner;
    OwnerEntries *const entries;
    RegistryLease(execution::PlanningDispatcher dispatcher, OwnerEntries *value)
        : owner(std::move(dispatcher)), entries(value) {}
    ~RegistryLease() noexcept {
        owner.release_native([entries = entries] { delete entries; });
    }
};
struct OwnerToken final {
    const std::shared_ptr<RegistryLease> registry;
    uint64_t id;
    const bool factory;
    OwnerToken(std::shared_ptr<RegistryLease> value, uint64_t token, bool is_factory)
        : registry(std::move(value)), id(token), factory(is_factory) {}
    ~OwnerToken() noexcept {
        if (!id) return; // An unpublished observer registration may fail.
        registry->owner.release_native([entries = registry->entries, id = id, factory = factory] {
            if (factory) entries->factories.erase(id);
            else entries->observers.erase(id);
        });
    }
};
class OwnerObserver final : public AdaptiveMaterializationObserver {
public:
    explicit OwnerObserver(std::shared_ptr<OwnerToken> token) : token_(std::move(token)) {}
    void completed(uint32_t stage, std::shared_ptr<const Materialization> source) override {
        token_->registry->owner.invoke([&](execution::PlanningOwnerAccess &) { actual().completed(stage, std::move(source)); });
    }
    void invalidated(const TaskIdentity &identity, const std::string &reason) override {
        token_->registry->owner.invoke([&](execution::PlanningOwnerAccess &) { actual().invalidated(identity, reason); });
    }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(
            std::shared_ptr<const Materialization> current, uint32_t port) override {
        std::optional<AdaptiveShuffleStatistics> result;
        token_->registry->owner.invoke([&](execution::PlanningOwnerAccess &) {
            auto statistics = actual().shuffle_statistics(std::move(current), port);
            if (statistics) {
                // Cross only immutable runtime identity and copied counters,
                // never an alias into a planning object or its completion cell.
                result = AdaptiveShuffleStatistics{statistics->source, statistics->port,
                    std::make_shared<const std::vector<uint64_t>>(*statistics->bucket_bytes)};
            }
        });
        return result;
    }
    void close(std::exception_ptr error) override {
        token_->registry->owner.invoke([&](execution::PlanningOwnerAccess &) { actual().close(error); });
    }
private:
    AdaptiveMaterializationObserver &actual() const {
        token_->registry->owner.assert_owner_thread();
        return *token_->registry->entries->observers.at(token_->id);
    }
    const std::shared_ptr<OwnerToken> token_;
};
} // namespace
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(std::vector<NativeShuffleQueryStageBinding> bindings) {
    require(!bindings.empty(), "native AQE empty actual Exchange mapping");
    std::set<uint32_t> ids;
    std::set<std::pair<uint32_t,uint32_t>> ports;
    for (const auto &binding : bindings)
        require(binding.exchange && binding.shuffle_id >= 0 && binding.buckets > 1 &&
            binding.exchange->output_partitioning() &&
            binding.exchange->output_partitioning()->num_partitions() == int64_t(binding.buckets) &&
            ids.insert(binding.exchange_id).second &&
            ports.emplace(binding.producer_stage,binding.output_port).second,
            "native AQE invalid actual Exchange mapping");
    auto frozen = std::make_shared<const std::vector<NativeShuffleQueryStageBinding>>(std::move(bindings));
    return [frozen](std::shared_ptr<const ExecutionPlanSnapshot> definition) {
        return std::make_unique<Observer>(frozen, std::move(definition));
    };
}
NativeMaterializationObserverFactory make_native_shuffle_query_stage_observer(
        std::vector<NativeShuffleQueryStageBinding> bindings,
        execution::PlanningDispatcher owner) {
    require(bool(owner), "native AQE requires planning owner");
    owner.assert_owner_thread();
    // Reuse the original actual-Exchange qualification before registering.
    (void)make_native_shuffle_query_stage_observer(bindings);
    auto entries = std::make_unique<OwnerEntries>();
    auto registry = std::make_shared<RegistryLease>(std::move(owner), entries.get());
    entries.release(); // RegistryLease now provides explicit owner destruction.
    const auto id = registry->entries->allocate();
    auto token = std::make_shared<OwnerToken>(registry, id, true);
    registry->entries->factories.emplace(id, std::move(bindings));
    return [token](std::shared_ptr<const ExecutionPlanSnapshot> definition) {
        auto observer_token = std::make_shared<OwnerToken>(token->registry, 0, false);
        const auto observer_id = token->registry->owner.invoke([&](execution::PlanningOwnerAccess &) {
            token->registry->owner.assert_owner_thread();
            auto &entries = *token->registry->entries;
            auto factory = make_native_shuffle_query_stage_observer(entries.factories.at(token->id));
            auto actual = factory(std::move(definition));
            const auto id = entries.allocate();
            entries.observers.emplace(id, std::move(actual));
            return id;
        });
        observer_token->id = observer_id;
        return std::make_unique<OwnerObserver>(std::move(observer_token));
    };
}
} // namespace cspark
