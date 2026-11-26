#include "lemo/cli/native_aqe_observer.hpp"
#include "native_rdd_graph_compiler.hpp"
#include "lemo/cli/native_source_aqe_observer.hpp"
#include "lemo/master/native_job.hpp"
#include "lemo/cli/native_adaptive_spark_plan.hpp"
#include "lemo/cli/native_aqe_shuffle_read.hpp"
#include "lemo/cli/native_shuffle_map_sizes.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/adaptive/adaptive_execution_context.hpp"
#include "lemo/execution/query_execution_errors.hpp"
#include "lemo/execution/exchange/exchange.hpp"
#include "lemo/execution/adaptive/result_query_stage_exec.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include <algorithm>
#include <functional>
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
    static std::shared_ptr<Submission> create(e::PlanningObjectIdentity key, int32_t mappers, int32_t reducers, int32_t shuffle,
            bool revocable = false, std::optional<e::PlanningObjectIdentity> reader_key = {}, int32_t lowering_mappers = -1) {
        auto value = std::shared_ptr<Submission>(new Submission(key, mappers, reducers, shuffle, revocable, reader_key ? *reader_key : key,lowering_mappers < 0 ? mappers : lowering_mappers));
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
    execution::PlanningRDD::Ptr get_shuffle_rdd(const ShufflePtr &exchange, const execution::PartitionSpecs &specs, execution::PlanningRDD::Ptr lineage) override {
        check(exchange);
        require(revocable_,"AQE reader requires controller-owned Shuffle runtime");
        auto access = e::CurrentAccess::get();
        auto source = access.cast<const NativeShuffledPlanningRDD>(lineage);
        require(bool(source),"actual native AQE Shuffle reader lineage unavailable");
        require(bool(reader_generation_), "native AQE reader requires actual current selected materialization");
        require(access.matches_identity(reader_key_,source->region()),"source reader is not the original lowering-issued Exchange");
        validate_native_aqe_shuffle_reader(access.cast<const e::exchange::ShuffleExchangeLike>(source->region()),source,shuffle_id_,lowering_mappers_,reducers_);
        return NativeAQEShuffleReadPlanningRDD::create(access,source,reader_generation_,specs);
    }
    void select_reader_source(const std::shared_ptr<const Materialization> &source, const std::vector<uint32_t> &maps, uint32_t port) {
        require(revocable_ && !reader_generation_,"source Shuffle read generation already issued");
        reader_generation_ = NativeAQEShuffleReadGeneration::from_authenticated(source,maps,port,reducers_,lowering_mappers_);
        selected_source_ = source;
    }
    void bind_source_alias(const ShufflePtr &exchange,const ShufflePtr &original) {
        auto access = e::CurrentAccess::get();
        require(revocable_ && !revoked_ && access.matches_identity(reader_key_,original),
            "source runtime alias lacks its original lowering identity");
        if (access.matches_identity(key_,exchange) ||
                std::any_of(source_aliases_.begin(),source_aliases_.end(),
                    [&](const auto &key) { return access.matches_identity(key,exchange); })) return;
        source_aliases_.push_back(access.identity_key(exchange));
    }
    bool revoked() const { return revoked_; }
    std::shared_ptr<const Materialization> selected_source() const { return selected_source_.lock(); }
    void remember_historical_source(const std::shared_ptr<const Materialization> &source) {
        require(revoked_,"historical replacement requires a revoked source cell");
        selected_source_ = source; // Weak authenticated witness; never selects outputs.
    }
    void assert_reader_current() const {
        require(bool(reader_generation_),"native Result handoff requires an authenticated full-map reader generation");
        reader_generation_->assert_current();
    }
    void revoke() {
        require(revocable_, "only source-owned runtime may be revoked"); revoked_ = true; map_sizes_.reset();
        selected_source_.reset();
        if (reader_generation_) reader_generation_->revoke();
    }
    void invalidate_map_sizes() { map_sizes_.reset(); } // Revoke derived statistics only, never outputs.
    void statistics(c::BigInt bytes, c::BigInt rows, NativeShuffleMapSizes map_sizes) {
        require(!statistics_, "native Shuffle statistics already settled");
        statistics_.emplace(std::move(bytes), std::move(rows));
        map_sizes_.emplace(std::move(map_sizes));
    }
private:
    explicit Submission(e::PlanningObjectIdentity key, int32_t mappers, int32_t reducers, int32_t shuffle, bool revocable,
            e::PlanningObjectIdentity reader_key, int32_t lowering_mappers)
        : key_(std::move(key)), reader_key_(std::move(reader_key)), signal_(aq::NativeMaterializationSignal::create()), mappers_(mappers), reducers_(reducers), lowering_mappers_(lowering_mappers), shuffle_id_(shuffle), revocable_(revocable) {}
    void check(const ShufflePtr &exchange) const {
        require(!revoked_, "native source Shuffle runtime has been invalidated or closed");
        auto access = e::CurrentAccess::get();
        require(access.matches_identity(key_,exchange) ||
            std::any_of(source_aliases_.begin(),source_aliases_.end(),
                [&](const auto &key) { return access.matches_identity(key,exchange); }), "foreign native Shuffle runtime");
    }
    const e::PlanningObjectIdentity key_;
    const e::PlanningObjectIdentity reader_key_;
    std::vector<e::PlanningObjectIdentity> source_aliases_; // Registry-issued identities only; no graph ownership.
    const aq::NativeMaterializationSignal signal_;
    const int32_t mappers_, reducers_, lowering_mappers_, shuffle_id_;
    const bool revocable_;
    bool revoked_ = false;
    std::shared_ptr<NativeAQEShuffleReadGeneration> reader_generation_;
    std::weak_ptr<const Materialization> selected_source_;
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
// ExecutionPlanSnapshot contains sealed owned plan values and validation,
// never a managed graph, callback, native Job attachment or output selection.
template<> struct NativeQualification<std::shared_ptr<const ExecutionPlanSnapshot>> {
    static std::shared_ptr<const ExecutionPlanSnapshot> prepare(std::shared_ptr<const ExecutionPlanSnapshot> value) { return value; }
    static void validate(const std::shared_ptr<const ExecutionPlanSnapshot> &value) {
        if (!value) throw std::invalid_argument("missing admitted execution definition");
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
    static Prepared prepare(e::PlanningOwnerAccess &access, const std::vector<Binding> &bindings,
            bool allow_empty = false, bool allow_single_bucket = false) {
        require(allow_empty || !bindings.empty(), "native AQE empty actual Exchange mapping");
        std::set<uint32_t> ids;
        std::set<std::pair<uint32_t, uint32_t>> ports;
        std::vector<StoredBinding> stored;
        stored.reserve(bindings.size());
        for (const auto &binding : bindings) {
            require(binding.exchange && binding.shuffle_id >= 0 && binding.buckets >= (allow_single_bucket ? 1u : 2u) &&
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
void authenticate_source(const ExecutionPlanSnapshot &definition, const Binding &binding, const Materialization &source,
        const std::string &original_sha = {}) {
        const auto &stats = source.statistics;
        require(source.generation > 0 && stats.query_id == definition.query() &&
            stats.plan_sha256 == (original_sha.empty() ? definition.sha256() : original_sha) && stats.stage_id == binding.producer_stage,
            "native AQE source differs from query definition");
        const auto &stages = definition.plan().stages;
        const auto stage = std::find_if(stages.begin(), stages.end(), [&](const auto &s) { return s.id == binding.producer_stage; });
        require(stage != stages.end() && stats.selected.size() == stage->tasks.size() &&
            source.blocks.producers.size() == stats.selected.size(), "native AQE incomplete selected source");
        std::set<uint32_t> tasks;
        std::map<std::pair<uint32_t,uint32_t>, PartitionStatistics> computed;
        std::vector<TaskIdentity> selected;
        for (const auto &manifest : source.blocks.producers) {
            require(bool(manifest), "native AQE null selected manifest");
            const auto &id = manifest->identity;
            const auto task = definition.find_task(binding.producer_stage, id.task_id);
            require(id.query_id == stats.query_id && id.stage_id == stats.stage_id && task &&
                tasks.insert(id.task_id).second, "native AQE selected source identity differs");
            const auto layout = definition.task_base(id.stage_id, task->native_variant)->bind(*task, id, "/validate");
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
        // A completed zero-map Stage has no manifests or bucket summaries.
        // Its frozen empty Task set, not a missing mapper or a zero row count,
        // proves the empty Shuffle. The exact summary comparison above still
        // rejects fabricated bucket statistics for this domain.
        if (!stage->tasks.empty()) for (uint32_t bucket=0; bucket<binding.buckets; ++bucket)
            require(computed.count({binding.output_port, bucket}) == 1, "native AQE missing Shuffle bucket");

}
struct SelectedShuffleStatistics {
    c::BigInt bytes, rows;
    aq::NativeMaterializationMapStats map_stats;
};
// Called only after authenticate_source proves complete selected output. Spark
// completes a zero-map Shuffle with null MapStats, distinct from nonempty maps
// whose output sizes are all zero. Native runtime row/byte facts remain known.
SelectedShuffleStatistics selected_shuffle_statistics(const Binding &binding, const Materialization &source) {
    if (source.statistics.selected.empty()) return {0,0,aq::NativeMaterializationMapStats::null()};
    std::vector<uint64_t> bytes;
    c::BigInt total = 0, rows = 0;
    for (uint32_t bucket=0; bucket<binding.buckets; ++bucket) {
        const auto &part = source.statistics.port_partitions.at({binding.output_port,bucket});
        bytes.push_back(part.stored_bytes); total += part.stored_bytes; rows += part.rows;
    }
    return {std::move(total),std::move(rows),aq::NativeMaterializationMapStats::create(binding.shuffle_id,std::move(bytes))};
}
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
NativeRDDExecution lower_native_rdd_execution(execution::PlanningRDD::Ptr root,
    physical::PlanIdentity identity, physical::SessionId session, const std::optional<Schema> &storage_output_schema,
    execution::PlanningDispatcher owner, NativeJobCaptures *captures, const std::vector<NativeRDDPath> &source_read_paths) {
    return NativeRDDGraphCompiler::lower(root, identity, session, storage_output_schema, std::move(owner),
        captures, source_read_paths, make_native_shuffle_query_stage_observer);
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

namespace lemo {
namespace e = execution;
namespace aq = execution::adaptive;
namespace c = catalyst;
namespace nd = native_aqe_detail;
e::SparkPlan::Ptr native_adaptive_task_plan(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr plan) {
    if (!plan) throw e::UnsupportedQueryExecutionPath("native AQE Task validation requires a physical plan");
    if (auto read = access.cast<const aq::AQEShuffleReadExec>(plan)) {
        auto stage = access.cast<const aq::ShuffleQueryStageExec>(read->child());
        if (!stage) throw e::UnsupportedQueryExecutionPath("native AQE reader must reference its actual Shuffle Stage");
        return native_adaptive_task_plan(access,stage->plan());
    }
    if (auto stage = access.cast<const aq::ShuffleQueryStageExec>(plan))
        return native_adaptive_task_plan(access,stage->plan());
    if (auto reused = access.cast<const e::exchange::ReusedExchangeExec>(plan)) {
        const auto output = reused->output(), original = reused->child()->output();
        if (output.size() == original.size() && std::equal(output.begin(), output.end(), original.begin(),
                [](const auto &left, const auto &right) { return left->fast_equals(*right); }))
            return native_adaptive_task_plan(access,reused->child());
    }
    e::SparkPlan::Children children;
    bool changed = false;
    for (auto child : plan->children()) {
        auto native = native_adaptive_task_plan(access,child);
        changed |= native != child; children.push_back(native);
    }
    // Do not copy Stage tags back into their original Exchange, or let
    // structural equality discard the exact child replacement.
    return changed ? plan->make_copy(std::move(children)) : plan;
}
struct NativeSourceShuffleStageRegistry::State final : e::PlanningHeapObject {
    using Derived = std::vector<std::pair<cppgc::Member<const e::exchange::ShuffleExchangeLike>,uint32_t>>;
    using RuntimeEntry = std::tuple<c::QualifiedNative<std::shared_ptr<nd::Submission>>, cppgc::Member<const aq::MaterializationOutcome>>;
    using Runtimes = std::map<uint32_t, RuntimeEntry>;
    using Registration = std::pair<cppgc::Member<const aq::ShuffleQueryStageExec>, cppgc::Member<const aq::StageMaterializationSubmission>>;
    using Registrations = std::map<uint32_t, std::vector<Registration>>;
    using Maps = std::map<uint32_t, std::vector<uint32_t>>;
    using RetiredStages = std::vector<cppgc::Member<const aq::ShuffleQueryStageExec>>;
    using Readers = std::map<uint32_t,cppgc::Member<const e::PlanningRDD>>;
    using Parents = std::map<uint32_t,std::set<uint32_t>>;
    using Snapshot = c::QualifiedNative<std::shared_ptr<const ExecutionPlanSnapshot>>;
    using GCArgs = std::tuple<cppgc::Member<const nd::Factory>, std::string, std::string, Maps, Runtimes, Registrations, std::set<uint32_t>, RetiredStages, Readers, Snapshot, Parents>;
    friend struct c::NodeFactory<State>;
    // Immutable dependency evidence derived from the original EP, never a
    // scheduling graph or another source of selected-output state.
    static Parents dependency_graph(const ExecutionPlanSnapshot &definition,
            const std::vector<NativeShuffleQueryStageBinding> &bindings) {
        if (bindings.size()<2) return {}; // Preserve the original single-domain contract.
        std::map<uint32_t,const NativeShuffleQueryStageBinding *> producers;
        for (const auto &binding:bindings)
            nd::require(producers.emplace(binding.producer_stage,&binding).second,
                "source Hash DAG requires one authenticated output per producer Stage");
        nd::require(definition.plan().stages.size()==bindings.size()+1,
            "source Hash DAG has an unbound execution Stage");
        Parents graph;
        for (const auto &stage:definition.plan().stages) {
            nd::require(stage.id==definition.plan().result_stage || producers.count(stage.id),
                "source Hash DAG has a foreign producer Stage");
            auto &parents=graph[stage.id];
            for (const auto &task:stage.tasks)for (const auto &input:task.inputs)if (input.producer) {
                const auto found=producers.find(input.producer->stage_id);
                nd::require(found!=producers.end() && input.producer->port==found->second->output_port,
                    "source Hash DAG edge has a foreign producer or output port");
                parents.insert(found->second->exchange_id);
            }
        }
        return graph;
    }
    // Source Job metadata retains dependencies even when an execution Stage
    // has no Tasks. Task inputs alone cannot recover that graph.
    static Parents source_dependency_graph(const ExecutionPlanSnapshot &definition,
            const NativeJobCompilation &job, const std::vector<ReplanBinding> &bindings,
            std::set<uint32_t> &required, bool verify_required = true) {
        nd::require(execution_plan_matches_validation(definition.plan(),job.definition),
            "source registry Job and installed definition have different validation");
        std::map<uint32_t,const NativeShuffleQueryStageBinding *> cuts;
        std::map<uint32_t,const NativeShuffleQueryStageBinding *> producers;
        for (const auto &value : bindings) {
            const auto &b = value.binding;
            nd::require(cuts.emplace(b.exchange_id,&b).second && producers.emplace(b.producer_stage,&b).second,
                "source registry graph requires unique cuts and producer Stages");
        }
        std::map<int32_t,const NativeCompiledStage *> stages;
        std::set<uint32_t> execution_stages;
        for (const auto &stage : job.stages) {
            nd::require(!stage.broadcast && stage.provenance && stages.emplace(stage.id,&stage).second &&
                execution_stages.insert(stage.execution_stage).second,
                "source registry Job has a foreign or duplicate Stage");
            if (stage.id == job.result_stage) {
                nd::require(!stage.exchange && !stage.shuffle_id && stage.execution_stage == definition.plan().result_stage &&
                    stage.output_port == definition.plan().result_port,
                    "source registry Job changed its terminal Result role");
            } else {
                const auto cut = stage.exchange ? cuts.find(*stage.exchange) : cuts.end();
                nd::require(cut != cuts.end() && stage.shuffle_id && *stage.shuffle_id == cut->second->shuffle_id &&
                    stage.execution_stage == cut->second->producer_stage && stage.output_port == cut->second->output_port,
                    "source registry Job has a foreign Shuffle role");
            }
        }
        nd::require(stages.count(job.result_stage) && stages.size() == cuts.size()+1 &&
            execution_stages.size() == definition.plan().stages.size(),"source registry Job omitted an execution domain");
        Parents graph;
        for (const auto &entry : stages) {
            const auto &stage = *entry.second;
            auto &parents = graph[stage.execution_stage];
            for (auto id : stage.parents) {
                const auto parent = stages.find(id);
                nd::require(parent != stages.end() && parent->second->exchange && id != entry.first,
                    "source registry Job has a foreign parent or self dependency");
                nd::require(parents.insert(*parent->second->exchange).second,
                    "source registry Job repeats a Shuffle parent");
            }
        }
        for (const auto &stage : definition.plan().stages) {
            nd::require(graph.count(stage.id),"source registry Job has an unbound execution Stage");
            for (const auto &task : stage.tasks) for (const auto &input : task.inputs) if (input.producer) {
                const auto parent = producers.find(input.producer->stage_id);
                nd::require(parent != producers.end() && input.producer->port == parent->second->output_port &&
                    graph.at(stage.id).count(parent->second->exchange_id),
                    "source registry Task edge differs from its source Job parent");
            }
        }
        std::map<uint32_t,size_t> missing;
        std::map<uint32_t,std::vector<uint32_t>> children;
        std::vector<uint32_t> ready;
        for (const auto &stage : graph) {
            missing.emplace(stage.first,stage.second.size());
            if (stage.second.empty()) ready.push_back(stage.first);
            for (auto id : stage.second) children[cuts.at(id)->producer_stage].push_back(stage.first);
        }
        size_t visited = 0;
        while (!ready.empty()) {
            const auto id = ready.back(); ready.pop_back(); ++visited;
            for (auto child : children[id]) if (--missing.at(child) == 0) ready.push_back(child);
        }
        nd::require(visited == graph.size(),"source registry Job graph contains a cycle");
        std::set<uint32_t> seen;
        std::vector<uint32_t> pending{definition.plan().result_stage};
        while (!pending.empty()) {
            const auto id = pending.back(); pending.pop_back();
            if (!seen.insert(id).second) continue;
            for (auto cut : graph.at(id)) {
                required.insert(cut);
                pending.push_back(cuts.at(cut)->producer_stage);
            }
        }
        if (verify_required) for (const auto &value : bindings)
            nd::require(value.required == bool(required.count(value.binding.exchange_id)),
                "source registry cut has a foreign Result requirement witness");
        return graph;
    }
    static GCArgs prepare(e::PlanningOwnerAccess &access, std::shared_ptr<const ExecutionPlanSnapshot> definition,
            const std::vector<NativeShuffleQueryStageBinding> &bindings) {
        nd::require(bool(definition), "source registry requires an actual execution definition");
        auto factory = c::NodeFactory<nd::Factory>::make(access, bindings, true, true);
        Maps maps; Readers readers;
        for (const auto &binding : bindings) {
            const auto &stages = definition->plan().stages;
            auto stage = std::find_if(stages.begin(), stages.end(), [&](const auto &s) { return s.id == binding.producer_stage; });
            nd::require(stage != stages.end() && stage->tasks.size() <= size_t(INT32_MAX) && binding.buckets <= uint32_t(INT32_MAX),
                "source Shuffle layout exceeds original Stage/Int domain");
            auto exchange = std::find_if(stage->exchanges.begin(), stage->exchanges.end(), [&](const auto &x) { return x.id == binding.exchange_id; });
            nd::require(exchange != stage->exchanges.end() && exchange->kind == ExchangeKind::Hash &&
                exchange->port == binding.output_port && exchange->buckets == binding.buckets, "source Shuffle binding differs from actual EP");
            std::vector<uint32_t> tasks;
            for (const auto &task : stage->tasks) tasks.push_back(task.id);
            std::sort(tasks.begin(),tasks.end());
            auto reader = binding.reader;
            if (reader) {
                nd::require(stage->native_fragment && stage->native_fragment->output_schema == reader->input_schema(),
                    "source AQE reader layout differs from original EP producer");
                validate_native_aqe_shuffle_reader(binding.exchange,reader,binding.shuffle_id,reader->parent()->get_num_partitions(),int32_t(binding.buckets));
                readers.emplace(binding.exchange_id,access.member(e::PlanningRDD::Ptr(reader)));
            }
            maps.emplace(binding.exchange_id, std::move(tasks));
        }
        return {access.member(factory), definition->query(), definition->sha256(), std::move(maps), {}, {}, {}, {}, std::move(readers), c::qualify_native(definition), dependency_graph(*definition,bindings)};
    }
public:
    State(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
    void retain_from(e::PlanningBorrow<const State> before, std::shared_ptr<const ExecutionPlanSnapshot> base,
            const NativeJobCompilation &job) const {
        nd::require(before && !before->closed_ && !before->result_reads_ && before->claimed_ &&
            before->fields_.get<9>().get() == base && fields_.get<1>() == base->query(),
            "source registry revision has a stale or foreign base");
        const auto values = bindings();
        std::vector<ReplanBinding> graph_bindings;
        for (const auto &value : values) graph_bindings.push_back({value,{},false});
        std::set<uint32_t> required;
        auto parents = source_dependency_graph(*fields_.get<9>().get(),job,graph_bindings,required,false);
        for (const auto &old : before->bindings()) {
            if (!before->fields_.get<4>().count(old.exchange_id)) continue;
            const auto found = std::find_if(values.begin(),values.end(),[&](const auto &b) {
                return b.exchange_id == old.exchange_id;
            });
            nd::require(found != values.end() && found->exchange == old.exchange && found->reader == old.reader &&
                found->shuffle_id == old.shuffle_id && found->producer_stage == old.producer_stage &&
                found->output_port == old.output_port && found->buckets == old.buckets,
                "source registry revision changed an issued cut");
            fields_.get<4>().emplace(old.exchange_id,before->fields_.get<4>().at(old.exchange_id));
            if (auto records=before->fields_.get<5>().find(old.exchange_id);records!=before->fields_.get<5>().end())
                fields_.get<5>().emplace(old.exchange_id,records->second);
            if (before->fields_.get<6>().count(old.exchange_id)) fields_.get<6>().insert(old.exchange_id);
        }
        // StageStatistics deliberately retain the original query digest across
        // execution versions; current Task/layout authentication uses field 9.
        fields_.get<2>() = before->fields_.get<2>();
        fields_.get<7>() = before->fields_.get<7>();
        // Unissued retired cuts can reuse a physical planning object in the
        // fresh lowering. Their old aliases are not current-version witnesses.
        std::set<uint32_t> current_cuts;
        for (const auto &value : values) current_cuts.insert(value.exchange_id);
        for (const auto &alias : before->derived_.get<0>())
            if (current_cuts.count(alias.second)) derived_.get<0>().push_back(alias);
        historical_.get<0>() = before->historical_.get<0>();
        coalesced_stages_.get<0>() = before->coalesced_stages_.get<0>();
        archived_factories_.get<0>()=before->archived_factories_.get<0>();
        archived_factories_.get<0>().push_back(before->fields_.get<0>());
        fields_.get<10>().swap(parents);
        required_.swap(required);
        source_graph_=true;
        revision_base_ = c::qualify_native(base);
    }
    void claim_revision(e::PlanningBorrow<const State> before, std::shared_ptr<const ExecutionPlanSnapshot> base) const {
        nd::require(!claimed_ && !closed_ && before && before->claimed_ && !before->closed_ &&
            !before->result_reads_ && revision_base_ && revision_base_->get() == base && before->fields_.get<9>().get() == base,
            "source registry installation receipt is stale");
        claimed_ = true;
    }
    void bind_compiled_aliases(const std::shared_ptr<const ExecutionPlanSnapshot> &base,
            const std::shared_ptr<const ExecutionPlanSnapshot> &definition,
            const std::vector<ReplanBinding> &witnesses) const {
        nd::require(!claimed_ && !closed_ && revision_base_ && revision_base_->get()==base &&
            fields_.get<9>().get()==definition,"compiled aliases require their actual prepared registry version");
        auto access=e::CurrentAccess::get();
        const auto values=bindings();
        auto derived=derived_.get<0>();
        std::map<const e::exchange::ShuffleExchangeLike *,uint32_t> owners;
        for (const auto &value : values) owners.emplace(&*value.exchange,value.exchange_id);
        for (const auto &alias : derived) {
            const auto inserted=owners.emplace(&*access.local(alias.first),alias.second);
            nd::require(inserted.second || inserted.first->second==alias.second,"prepared registry has conflicting Exchange aliases");
        }
        for (const auto &witness : witnesses) {
            const auto &b=witness.binding;
            const auto found=std::find_if(values.begin(),values.end(),[&](const auto &value) { return value.exchange_id==b.exchange_id; });
            nd::require(found!=values.end() && found->exchange==b.exchange && found->reader==b.reader &&
                found->shuffle_id==b.shuffle_id && found->producer_stage==b.producer_stage &&
                found->output_port==b.output_port && found->buckets==b.buckets && witness.required==bool(required_.count(b.exchange_id)),
                "compiled Exchange witness differs from the prepared registry cut");
            for (auto alias : witness.aliases) {
                const auto inserted=owners.emplace(&*alias,b.exchange_id);
                nd::require(inserted.second || inserted.first->second==b.exchange_id,"compiled Exchange alias belongs to another cut");
                if (inserted.second) derived.emplace_back(access.member(alias),b.exchange_id);
            }
        }
        derived_.get<0>().swap(derived);
    }
    void Trace(cppgc::Visitor *v) const override { PlanningHeapObject::Trace(v); fields_.Trace(v); derived_.Trace(v); historical_.Trace(v); coalesced_stages_.Trace(v); archived_factories_.Trace(v); v->Trace(admitted_result_); }
    std::vector<NativeShuffleQueryStageBinding> bindings() const {
        auto access=e::CurrentAccess::get();auto values=access.local(fields_.get<0>())->bindings();
        for(auto &binding:values) {
            const auto reader=fields_.get<8>().find(binding.exchange_id);
            if(reader!=fields_.get<8>().end())binding.reader=access.cast<const NativeShuffledPlanningRDD>(access.local(reader->second));
        }
        return values;
    }
    bool required_source(uint32_t producer) const {
        const auto &plan=fields_.get<9>().get()->plan();
        if (source_graph_) {
            if (producer == plan.result_stage) return true;
            const auto values = bindings();
            return std::any_of(values.begin(),values.end(),[&](const auto &value) {
                return value.producer_stage == producer && required_.count(value.exchange_id);
            });
        }
        std::set<uint32_t> seen;std::vector<uint32_t> pending{plan.result_stage};
        while(!pending.empty()) {
            const auto id=pending.back();pending.pop_back();
            if(id==producer)return true;
            if(!seen.insert(id).second)continue;
            const auto stage=std::find_if(plan.stages.begin(),plan.stages.end(),[&](const auto &s) { return s.id==id; });
            nd::require(stage!=plan.stages.end(),"source registry dependency is absent");
            for(const auto &task:stage->tasks)for(const auto &input:task.inputs)
                if(input.producer)pending.push_back(input.producer->stage_id);
        }
        return false;
    }
    NativeShuffleQueryStageBinding binding(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const {
        const auto values = bindings();
        for (const auto &value : values) if (value.exchange == exchange) return value;
        auto access = e::CurrentAccess::get();
        for (const auto &derived : derived_.get<0>()) if (access.local(derived.first) == exchange)
            for (const auto &value : values) if (value.exchange_id == derived.second) return value;
        throw std::invalid_argument("source registry has no exact lowered Exchange identity");
    }
    void validate_replan_base(const std::shared_ptr<const ExecutionPlanSnapshot> &base) const {
        nd::require(!closed_ && claimed_ && !result_reads_ && base && base == fields_.get<9>().get(),
            "source replan compilation requires its actual installed registry version");
    }
    std::vector<ReplanBinding> replan_bindings(const std::shared_ptr<const ExecutionPlanSnapshot> &base) const {
        validate_replan_base(base);
        auto access = e::CurrentAccess::get();
        std::vector<ReplanBinding> result;
        for (auto b : bindings()) {
            const auto reader = fields_.get<8>().find(b.exchange_id);
            nd::require(reader != fields_.get<8>().end(),"source registry version lacks actual reader provenance");
            b.reader = access.cast<const NativeShuffledPlanningRDD>(access.local(reader->second));
            nd::require(bool(b.reader),"source registry version has foreign native reader lineage");
            validate_native_aqe_shuffle_reader(b.exchange,b.reader,b.shuffle_id,
                b.reader->parent()->get_num_partitions(),int32_t(b.buckets));
            ReplanBinding value{b,{},!source_graph_ || bool(required_.count(b.exchange_id))};
            for (const auto &alias : derived_.get<0>()) if (alias.second==b.exchange_id)
                value.aliases.push_back(access.local(alias.first));
            result.push_back(std::move(value));
        }
        return result;
    }
    void install_source_bindings(const std::shared_ptr<const ExecutionPlanSnapshot> &base,
            const std::shared_ptr<const ExecutionPlanSnapshot> &definition,
            const std::shared_ptr<const NativeJobCompilation> &job, bool read_specs_replayed,
            const std::vector<uint32_t> &retained_stages,
            const std::function<std::vector<ReplanBinding>(e::PlanningOwnerAccess &)> &bindings,
            const std::shared_ptr<const ExecutionPlanSnapshot> &installed) const {
        validate_replan_base(base);
        nd::require(installed && installed == definition && read_specs_replayed && job &&
            installed->query() == fields_.get<1>() && installed->plan().result_stage == base->plan().result_stage,
            "source registry requires the exact installed compiled suffix receipt");
        auto access = e::CurrentAccess::get();
        const auto next = bindings(access);
        std::set<uint32_t> required;
        auto parents = source_dependency_graph(*installed,*job,next,required);
        const std::set<uint32_t> retained(retained_stages.begin(),retained_stages.end());
        const auto old = replan_bindings(base);
        std::map<uint32_t,const ReplanBinding *> previous;
        for (const auto &value : old) previous.emplace(value.binding.exchange_id,&value);
        std::map<uint32_t,const PlanStage *> stages;
        for (const auto &stage : installed->plan().stages) stages.emplace(stage.id,&stage);
        std::vector<NativeShuffleQueryStageBinding> factory_bindings;
        // Retired, possibly pending source cells remain owned until the original
        // observer closes. Only current bindings can issue new source runtimes.
        auto maps = fields_.get<3>();
        auto readers = fields_.get<8>();
        Derived derived;
        std::set<uint32_t> current;
        std::map<const e::exchange::ShuffleExchangeLike *,uint32_t> aliases;
        const auto add_alias = [&](e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> alias,uint32_t id) {
            nd::require(bool(alias),"source registry version has a null Exchange alias");
            const auto owner = aliases.emplace(&*alias,id);
            nd::require(owner.second || owner.first->second == id,
                "source registry version assigns an Exchange object to different cuts");
            if (owner.second) derived.emplace_back(access.member(alias),id);
        };
        for (const auto &value : next) {
            const auto &b = value.binding;
            nd::require(current.insert(b.exchange_id).second,"source registry version repeats a cut");
            const auto found = previous.find(b.exchange_id);
            if (found != previous.end()) {
                const auto &before = found->second->binding;
                nd::require(retained.count(b.producer_stage) && before.exchange == b.exchange && before.reader == b.reader &&
                    before.shuffle_id == b.shuffle_id && before.producer_stage == b.producer_stage &&
                    before.output_port == b.output_port && before.buckets == b.buckets,
                    "source registry replaced an existing cut's actual runtime/reader coordinates");
                // Child substitutions issued during Worker admission remain
                // valid. They are never reconstructed by canonical equality.
                for (const auto &alias : derived_.get<0>()) if (alias.second == b.exchange_id)
                    add_alias(access.local(alias.first),b.exchange_id);
            } else {
                nd::require(!maps.count(b.exchange_id) && !retained.count(b.producer_stage),
                    "source registry reused a retired cut identity");
                const auto &stage = *stages.at(b.producer_stage);
                nd::require(stage.tasks.size() <= size_t(INT32_MAX) && b.buckets <= uint32_t(INT32_MAX) && b.reader,
                    "source registry new cut exceeds its native reader domain");
                validate_native_aqe_shuffle_reader(b.exchange,b.reader,b.shuffle_id,
                    b.reader->parent()->get_num_partitions(),int32_t(b.buckets));
                std::vector<uint32_t> tasks;
                for (const auto &task : stage.tasks) tasks.push_back(task.id);
                std::sort(tasks.begin(),tasks.end());
                maps.emplace(b.exchange_id,std::move(tasks));
                readers.emplace(b.exchange_id,access.member(e::PlanningRDD::Ptr(b.reader)));
            }
            factory_bindings.push_back(b);
            add_alias(b.exchange,b.exchange_id);
            for (auto alias : value.aliases) add_alias(alias,b.exchange_id);
        }
        for (const auto &value : old) if (retained.count(value.binding.producer_stage))
            nd::require(current.count(value.binding.exchange_id),"source registry omitted a retained cut");
        auto factory = c::NodeFactory<nd::Factory>::make(access,factory_bindings,true,true);
        auto archives = archived_factories_.get<0>();
        archives.push_back(fields_.get<0>());
        auto coalesced = coalesced_stages_.get<0>();
        for (auto it = coalesced.begin(); it != coalesced.end();)
            if (!retained.count(it->first)) it = coalesced.erase(it); else ++it;
        auto snapshot = c::qualify_native(installed);
        // Validation/allocation precedes publication. Do not replace State or
        // its original digest, runtime/outcome/registration/history objects.
        fields_.get<0>() = access.member(factory);
        fields_.get<3>().swap(maps);
        fields_.get<8>().swap(readers);
        fields_.get<9>() = std::move(snapshot);
        fields_.get<10>().swap(parents);
        derived_.get<0>().swap(derived);
        archived_factories_.get<0>().swap(archives);
        coalesced_stages_.get<0>().swap(coalesced);
        required_.swap(required);
        source_graph_ = true;
        admitted_result_ = nullptr;
    }
    NativeShuffleQueryStageBinding replan_input(e::PlanningBorrow<const aq::ShuffleQueryStageExec> stage,
            e::PlanningBorrow<const aq::AdaptiveExecutionContext> source_cache) const {
        nd::require(!closed_ && claimed_ && !result_reads_ && stage && !stage->has_failed(),
            "source replan requires a live actual Shuffle Stage");
        auto access = e::CurrentAccess::get();
        auto b = binding(stage->shuffle());
        const auto runtime = fields_.get<4>().find(b.exchange_id);
        const auto records = fields_.get<5>().find(b.exchange_id);
        const auto reader = fields_.get<8>().find(b.exchange_id);
        const bool submitted=records != fields_.get<5>().end() &&
            std::any_of(records->second.begin(),records->second.end(),[&](const auto &record) {
                return access.local(record.first) == stage;
            });
        const bool cached=source_cache && source_cache->find_stage(stage->plan()->canonicalized())==stage;
        nd::require(runtime != fields_.get<4>().end() && (submitted || cached) &&
            reader != fields_.get<8>().end() && !fields_.get<6>().count(b.exchange_id) &&
            !std::get<0>(runtime->second).get()->revoked() &&
            stage->runtime() == std::get<0>(runtime->second).get() &&
            stage->outcome() == access.local(std::get<1>(runtime->second)) &&
            stage->read_source() == access.local(reader->second),
            "source replan boundary is foreign, retired or revoked");
        b.reader = access.cast<const NativeShuffledPlanningRDD>(access.local(reader->second));
        nd::require(bool(b.reader),"source replan boundary has no actual native reader");
        validate_native_aqe_shuffle_reader(b.exchange,b.reader,b.shuffle_id,
            b.reader->parent()->get_num_partitions(),int32_t(b.buckets));
        return b;
    }
    e::SparkPlan::Ptr with_source_child(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange,
            e::SparkPlan::Ptr child) const {
        nd::require(!closed_ && !result_reads_ && child,"source Exchange reconstruction requires a live original domain");
        auto access = e::CurrentAccess::get();
        const auto b = binding(exchange);
        if (child == exchange->child()) return exchange;
        // A compiled source alias may still show QueryStages while the signed
        // canonical cut contains its normalized Task view. Compare against the
        // actual lowered computation, not the alias's transient child shape.
        const auto before = native_adaptive_task_plan(access,b.exchange->child());
        const auto after = native_adaptive_task_plan(access,child);
        if (!before->fast_equals(*after))
            throw e::UnsupportedQueryExecutionPath("source Exchange child substitution changes lowered computation");
        // Every substituted Shuffle edge is an issued original or a clone
        // constructed here. Equal foreign Exchanges cannot mint provenance.
        const std::function<void(e::SparkPlan::Ptr)> verify = [&](const auto &node) {
            if (auto reused = access.cast<const e::exchange::ReusedExchangeExec>(node)) {
                verify(reused->child());
                return;
            }
            if (auto shuffle = access.cast<const e::exchange::ShuffleExchangeLike>(node)) (void)binding(shuffle);
            if (auto stage = access.cast<const aq::ShuffleQueryStageExec>(node)) {
                const auto source = binding(stage->shuffle());
                const auto found = fields_.get<4>().find(source.exchange_id);
                nd::require(found != fields_.get<4>().end() && !fields_.get<6>().count(source.exchange_id) &&
                    stage->runtime() == std::get<0>(found->second).get() && stage->outcome() == access.local(std::get<1>(found->second)),
                    "source child substitution contains a foreign or revoked Stage");
                return;
            }
            for (auto input : node->children()) verify(input);
        };
        verify(child);
        auto rebuilt = access.cast<const e::exchange::ShuffleExchangeLike>(exchange->make_copy({child}));
        nd::require(bool(rebuilt),"source Hash reconstruction changed Exchange type");
        derived_.get<0>().emplace_back(access.member(rebuilt),b.exchange_id);
        return rebuilt;
    }
    void claim(const ExecutionPlanSnapshot &definition) const {
        nd::require(!closed_ && !claimed_ && definition.query() == fields_.get<1>() && definition.sha256() == fields_.get<2>(),
            "source registry already claimed, closed or bound to another query definition");
        claimed_ = true;
    }
    ShuffleRuntime runtime_for(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const {
        nd::require(!closed_ && !result_reads_, "source runtime creation is closed after native Result read handoff");
        auto access = e::CurrentAccess::get(); const auto b = binding(exchange);
        auto found = fields_.get<4>().find(b.exchange_id);
        if (found == fields_.get<4>().end() || fields_.get<6>().count(b.exchange_id)) {
            const auto replay = found != fields_.get<4>().end() && historical_.get<0>().count(b.exchange_id) ?
                std::get<0>(found->second).get()->selected_source() : std::shared_ptr<const Materialization>{};
            // Renewal is requested by the controller while it creates a new
            // Stage. The observer never constructs a Stage or resets old cells.
            auto submission = nd::Submission::create(access.identity_key(exchange),
                static_cast<int32_t>(fields_.get<3>().at(b.exchange_id).size()), static_cast<int32_t>(b.buckets), b.shuffle_id, true,
                access.identity_key(b.exchange),fields_.get<8>().count(b.exchange_id) ?
                    access.cast<const NativeShuffledPlanningRDD>(access.local(fields_.get<8>().at(b.exchange_id)))->parent()->get_num_partitions() :
                    int32_t(fields_.get<3>().at(b.exchange_id).size()));
            c::PlanningFailure::Ptr closed;
            try { throw std::runtime_error("native source AQE query closed before Shuffle completion"); }
            catch (...) { closed = c::PlanningFailure::capture_current(access); }
            auto outcome = aq::MaterializationOutcome::from_signal(access, submission->signal(), closed);
            if (replay) {
                nd::require(replay->statistics.query_id == fields_.get<1>() && replay->statistics.plan_sha256 == fields_.get<2>(),
                    "historical replay belongs to another execution");
                auto producer = aq::MaterializationProducerGuard::create(access,outcome);
                settle_source(b,replay,submission,producer);
            }
            fields_.get<4>().insert_or_assign(b.exchange_id, RuntimeEntry{c::qualify_native(submission), access.member(outcome)});
            fields_.get<5>().erase(b.exchange_id);
            fields_.get<6>().erase(b.exchange_id);
            historical_.get<0>().erase(b.exchange_id);
            found = fields_.get<4>().find(b.exchange_id);
        }
        // Only binding() can authenticate an original or registry-derived
        // alias. Repeated actual cuts share this runtime/outcome even when
        // optional canonical Exchange reuse is disabled.
        std::get<0>(found->second).get()->bind_source_alias(exchange,b.exchange);
        (void)std::get<0>(found->second).get()->shuffle_id(exchange);
        const auto source = fields_.get<8>().find(b.exchange_id);
        return {aq::NativeShuffleRuntime::make(std::get<0>(found->second)), access.local(std::get<1>(found->second)),
            source == fields_.get<8>().end() ? e::PlanningRDD::Ptr{} : access.local(source->second)};
    }
    void attach(aq::StageMaterializationSubmission::Ptr record) const {
        nd::require(!closed_ && !result_reads_ && bool(record), "source registry requires a live controller submission before Result handoff");
        auto access = e::CurrentAccess::get(); auto stage = access.cast<const aq::ShuffleQueryStageExec>(record->stage());
        nd::require(bool(stage), "source registry accepts only actual Shuffle stage records");
        const auto b = binding(stage->shuffle()); const auto found = fields_.get<4>().find(b.exchange_id);
        nd::require(found != fields_.get<4>().end() && !fields_.get<6>().count(b.exchange_id), "source Shuffle runtime was not issued or has been invalidated");
        nd::require(stage->runtime() == std::get<0>(found->second).get() && stage->outcome() == access.local(std::get<1>(found->second)),
            "source Stage does not use the registry's exact runtime/outcome");
        const auto reader = fields_.get<8>().find(b.exchange_id);
        nd::require(stage->read_source() == (reader == fields_.get<8>().end() ? e::PlanningRDD::Ptr{} : access.local(reader->second)),
            "source Stage does not use the registry's exact reader lineage");
        auto &records = fields_.get<5>()[b.exchange_id];
        for (const auto &existing : records) if (access.local(existing.second) == record) return;
        records.emplace_back(access.member(stage), access.member(record));
        // A reused controller can register after the native Future completed
        // but before publication. Source onComplete must still reach its queue.
        if (stage->outcome()->ready()) record->deliver_ready();
    }
    bool retired_publication(e::PlanningBorrow<const aq::ShuffleQueryStageExec> stage) const {
        auto access = e::CurrentAccess::get();
        if (!stage || !stage->is_materialized() ||
                std::none_of(fields_.get<7>().begin(),fields_.get<7>().end(),
                    [&](const auto &retired) { return access.local(retired) == stage; })) return false;
        const auto runtime = std::dynamic_pointer_cast<nd::Submission>(stage->runtime());
        const auto reader = fields_.get<8>().find(binding(stage->shuffle()).exchange_id);
        // The retired list was populated only from authenticated registrations.
        // This is an old publication witness, never a selected-output entry.
        return nd::Submission::is_issued(runtime) && runtime->revoked() && reader != fields_.get<8>().end() &&
            stage->read_source() == access.local(reader->second);
    }
    void preserve_historical_stage(e::PlanningBorrow<const aq::ShuffleQueryStageExec> stage,e::SparkPlan::Ptr current) const {
        auto access = e::CurrentAccess::get();
        nd::require(!closed_ && !result_reads_ && current && bindings().size() >= 2 &&
            !access.cast<const aq::ResultQueryStageExec>(current) && stage && stage->is_materialized(),
            "historical recovery requires a published upstream in the active Hash DAG");
        const auto b = binding(stage->shuffle());
        const auto entry = fields_.get<4>().find(b.exchange_id);
        const auto records = fields_.get<5>().find(b.exchange_id);
        nd::require(fields_.get<6>().count(b.exchange_id) && entry != fields_.get<4>().end() && records != fields_.get<5>().end() &&
            stage->runtime() == std::get<0>(entry->second).get() && stage->outcome() == access.local(std::get<1>(entry->second)) &&
            std::get<0>(entry->second).get()->revoked() && fields_.get<8>().count(b.exchange_id) &&
            stage->read_source() == access.local(fields_.get<8>().at(b.exchange_id)) &&
            std::any_of(records->second.begin(),records->second.end(),[&](const auto &record) { return access.local(record.first) == stage; }),
            "historical upstream is not the registry's exact revoked publication");
        size_t visible=0;bool hidden=false;
        std::set<uint32_t> visiting;
        std::set<const aq::MaterializationOutcome *> verified;
        const std::function<std::set<uint32_t>(e::SparkPlan::Ptr,size_t)> visit =
            [&](e::SparkPlan::Ptr node,size_t level) -> std::set<uint32_t> {
            if (auto read=access.cast<const aq::AQEShuffleReadExec>(node))
                nd::require(admits_intermediate_read(read),"historical Hash DAG has an unadmitted read rewrite");
            if (auto parent=access.cast<const aq::ShuffleQueryStageExec>(node)) {
                const auto domain=binding(parent->shuffle());
                const auto runtime=fields_.get<4>().find(domain.exchange_id);
                const auto registered=fields_.get<5>().find(domain.exchange_id);
                const auto reader=fields_.get<8>().find(domain.exchange_id);
                const bool current_publication = runtime!=fields_.get<4>().end() && registered!=fields_.get<5>().end() &&
                    reader!=fields_.get<8>().end() && parent->runtime()==std::get<0>(runtime->second).get() &&
                    parent->outcome()==access.local(std::get<1>(runtime->second)) && parent->read_source()==access.local(reader->second) &&
                    (level==0 || parent->is_materialized()) &&
                    std::any_of(registered->second.begin(),registered->second.end(),[&](const auto &record) { return access.local(record.first)==parent; });
                nd::require(current_publication || (level>0 && retired_publication(parent)),
                    "historical Hash DAG lost an actual registered source Stage");
                hidden|=level>0 && domain.exchange_id==b.exchange_id && parent->outcome()==stage->outcome();
                const auto publication = &*parent->outcome();
                if (!verified.count(publication)) {
                    nd::require(visiting.insert(domain.exchange_id).second,"historical Hash DAG contains a cycle");
                    const auto parents=visit(parent->shuffle()->child(),level+1);
                    nd::require(parents==fields_.get<10>().at(domain.producer_stage),
                        "historical Hash DAG changed an authenticated dependency edge");
                    visiting.erase(domain.exchange_id);verified.insert(publication);
                }
                return {domain.exchange_id};
            }
            nd::require(!access.cast<const e::exchange::ShuffleExchangeLike>(node),"historical Hash DAG has an unmaterialized Shuffle");
            std::set<uint32_t> parents;
            for (auto child:node->children()) {
                const auto branch=visit(child,level);parents.insert(branch.begin(),branch.end());
            }
            return parents;
        };
        current->foreach([&](const auto &node) {
            if (auto outer=access.cast<const aq::ShuffleQueryStageExec>(node)) { ++visible;(void)visit(outer,0); }
        });
        nd::require(visible>0 && hidden,"historical upstream is not hidden in the authenticated source Hash DAG");
        historical_.get<0>().insert(b.exchange_id);
    }
    void install_shuffle_revision(std::shared_ptr<const ExecutionPlanSnapshot> base,
            std::shared_ptr<const ExecutionPlanSnapshot> proposed,e::SparkPlan::Ptr plan) const {
        auto access = e::CurrentAccess::get();
        auto exchange = access.cast<const e::exchange::ShuffleExchangeLike>(plan);
        nd::require(!closed_ && !result_reads_ && exchange &&
            base == fields_.get<9>().get() && proposed && proposed->query() == base->query(),
            "intermediate admission requires its exact installed base and Exchange");
        nd::require(dependency_graph(*proposed,bindings()) ==
            (source_graph_ ? dependency_graph(*base,bindings()) : fields_.get<10>()),
            "intermediate admission changed the authenticated source Hash DAG");
        const auto b = binding(exchange);
        nd::require(!coalesced_stages_.get<0>().count(b.producer_stage) && !fields_.get<4>().count(b.exchange_id) && !fields_.get<5>().count(b.exchange_id),
            "intermediate Shuffle must not be submitted before its receipt");
        const auto &stages = proposed->plan().stages;
        auto stage = std::find_if(stages.begin(),stages.end(),[&](const auto &value) { return value.id == b.producer_stage; });
        nd::require(stage != stages.end() && stage->shuffle_reads.size() == 1 && stage->shuffle_reads[0].revision == 1 &&
            stage->shuffle_reads[0].inputs.size() == 1 && !stage->tasks.empty(),"installed intermediate read lacks its declared domain");
        std::vector<uint32_t> maps;
        for (const auto &task : stage->tasks) maps.push_back(task.id);
        std::sort(maps.begin(),maps.end());
        const auto &old = fields_.get<3>().at(b.exchange_id);
        nd::require(maps.size() < old.size() && std::includes(old.begin(),old.end(),maps.begin(),maps.end()),
            "installed intermediate mapper domain is not an original subset");
        const auto input=stage->shuffle_reads[0].inputs[0].exchange;
        nd::require(std::none_of(coalesced_stages_.get<0>().begin(),coalesced_stages_.get<0>().end(),[&](const auto &entry) { return entry.second==input; }),
            "installed intermediate read cannot share a distributed input domain");
        fields_.get<3>().at(b.exchange_id) = std::move(maps);
        fields_.get<9>() = c::qualify_native(std::move(proposed));
        coalesced_stages_.get<0>().emplace(b.producer_stage,input);
    }
    bool has_admitted_intermediate_input(uint32_t exchange_id) const {
        return std::any_of(coalesced_stages_.get<0>().begin(),coalesced_stages_.get<0>().end(),
            [&](const auto &entry) { return entry.second == exchange_id; });
    }
    bool admits_intermediate_read(e::PlanningBorrow<const aq::AQEShuffleReadExec> read) const {
        if (coalesced_stages_.get<0>().empty() || !read || closed_) return false;
        auto access = e::CurrentAccess::get();
        auto stage = access.cast<const aq::ShuffleQueryStageExec>(read->child());
        if (!stage) return false;
        const auto &stages = fields_.get<9>().get()->plan().stages;
        const auto input=binding(stage->shuffle()).exchange_id;
        auto admitted=std::find_if(coalesced_stages_.get<0>().begin(),coalesced_stages_.get<0>().end(),[&](const auto &entry) { return entry.second==input; });
        if (admitted==coalesced_stages_.get<0>().end()) return false;
        auto middle = std::find_if(stages.begin(),stages.end(),[&](const auto &value) { return value.id == admitted->first; });
        if (middle == stages.end()) return false;
        const auto &group = middle->shuffle_reads.front();
        if (binding(stage->shuffle()).exchange_id != group.inputs.front().exchange ||
                read->partition_specs().size()+1 != group.boundaries.size()) return false;
        for (size_t i=0;i<read->partition_specs().size();++i) {
            const auto *spec = dynamic_cast<const e::CoalescedPartitionSpec *>(read->partition_specs()[i].get());
            if (!spec || spec->start_reducer_index != int32_t(group.boundaries[i]) ||
                    spec->end_reducer_index != int32_t(group.boundaries[i+1])) return false;
        }
        return true;
    }
    bool has_admitted_shuffle(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const {
        const auto b=binding(exchange);
        // An issued cell witnesses the decision already consumed for this
        // actual cut, including another occurrence in this creation traversal.
        // Retries cannot reopen optional admission for an attempted consumer.
        return coalesced_stages_.get<0>().count(b.producer_stage) || fields_.get<4>().count(b.exchange_id);
    }
    e::SparkPlan::Ptr restore_admitted_shuffle(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange,
            e::SparkPlan::Ptr child) const {
        const auto consumer=binding(exchange).producer_stage;
        if (!coalesced_stages_.get<0>().count(consumer))
            return fields_.get<4>().count(binding(exchange).exchange_id) ? e::SparkPlan::Ptr(exchange) : e::SparkPlan::Ptr{};
        auto access = e::CurrentAccess::get();
        const auto &stages = fields_.get<9>().get()->plan().stages;
        const auto &middle = *std::find_if(stages.begin(),stages.end(),[&](const auto &value) { return value.id == consumer; });
        const auto &group = middle.shuffle_reads.front();
        e::PartitionSpecs specs;
        for (size_t i=1;i<group.boundaries.size();++i)
            specs.push_back(std::make_shared<const e::CoalescedPartitionSpec>(int32_t(group.boundaries[i-1]),int32_t(group.boundaries[i])));
        size_t reads=0;
        const std::function<e::SparkPlan::Ptr(e::SparkPlan::Ptr)> restore = [&](e::SparkPlan::Ptr node)->e::SparkPlan::Ptr {
            auto read = access.cast<const aq::AQEShuffleReadExec>(node);
            auto stage = access.cast<const aq::ShuffleQueryStageExec>(read ? read->child() : node);
            if (!stage) {
                e::SparkPlan::Children children;
                for (auto nested : node->children()) children.push_back(restore(nested));
                return node->with_new_children(std::move(children));
            }
            nd::require(binding(stage->shuffle()).exchange_id == group.inputs.front().exchange,
                "admitted intermediate recovery found a foreign read domain");
            ++reads;
            return c::NodeFactory<aq::AQEShuffleReadExec>::make(access,stage,specs);
        };
        auto restored = restore(child);
        nd::require(reads == 1,"admitted intermediate recovery requires one actual read");
        return with_source_child(exchange,restored);
    }
    void confirm_terminal_coalescing(aq::StageMaterializationSubmission::Ptr record) const {
        if (bindings().size() <= 1) return; // Existing single-domain contract.
        auto access = e::CurrentAccess::get();
        nd::require(!closed_ && !result_reads_ && bindings().size() >= 2 && !admitted_result_ && record &&
            access.cast<const aq::ResultQueryStageExec>(record->stage()),"terminal coalescing confirmation requires its unique actual Result record");
        admitted_result_ = access.member(record);
    }
    void handoff_result_reads(aq::StageMaterializationSubmission::Ptr record) const {
        auto access = e::CurrentAccess::get();
        const auto result = record ? access.cast<const aq::ResultQueryStageExec>(record->stage()) :
            e::PlanningBorrow<const aq::ResultQueryStageExec>{};
        nd::require(!closed_ && !result_reads_ && result && !result->is_materialized(),
            "native Result handoff requires one pending source Result submission");
        const auto values = bindings();
        std::set<uint32_t> required = required_;
        if (!source_graph_) for (const auto &value : values)
            if(required_source(value.producer_stage))required.insert(value.exchange_id);
        nd::require(std::all_of(fields_.get<6>().begin(),fields_.get<6>().end(),
                [&](auto id) { return !required.count(id) || historical_.get<0>().count(id); }),
            "native Result recovery requires current ordinary Hash read domains");
        std::set<uint32_t> sources;
        std::set<uint32_t> visiting;
        std::set<const aq::MaterializationOutcome *> verified;
        const bool multiple_domains = values.size() > 1;
        const std::function<std::set<uint32_t>(e::SparkPlan::Ptr,size_t)> visit =
            [&](e::SparkPlan::Ptr node,size_t level) -> std::set<uint32_t> {
            if (const auto read = access.cast<const aq::AQEShuffleReadExec>(node)) {
                nd::require(!multiple_domains || (level == 0 && access.local(admitted_result_) == record) ||
                    (multiple_domains && level > 0 && admits_intermediate_read(read)),
                    "multi-domain coalesced Result read lacks its installed terminal receipt");
                const auto stage = access.cast<const aq::ShuffleQueryStageExec>(read->child());
                nd::require(bool(stage),"native Result read has no actual Shuffle Stage");
                const auto b = binding(stage->shuffle());
                uint32_t end = 0;
                for (const auto &spec : read->partition_specs()) {
                    const auto *coalesced = dynamic_cast<const e::CoalescedPartitionSpec *>(spec.get());
                    nd::require(coalesced && coalesced->start_reducer_index >= 0 &&
                        uint32_t(coalesced->start_reducer_index) == end &&
                        coalesced->end_reducer_index > coalesced->start_reducer_index &&
                        uint32_t(coalesced->end_reducer_index) <= b.buckets,
                        "native Result recovery cannot freeze skew/local/partial reducer domains");
                    end = uint32_t(coalesced->end_reducer_index);
                }
                nd::require(end == b.buckets,"native Result recovery requires complete reducer coverage");
            }
            if (const auto stage = access.cast<const aq::ShuffleQueryStageExec>(node)) {
                const auto b = binding(stage->shuffle());
                const auto entry = fields_.get<4>().find(b.exchange_id);
                const auto records = fields_.get<5>().find(b.exchange_id);
                const auto reader = fields_.get<8>().find(b.exchange_id);
                const bool current_publication = stage->is_materialized() && entry != fields_.get<4>().end() &&
                    records != fields_.get<5>().end() && reader != fields_.get<8>().end() &&
                    stage->runtime() == std::get<0>(entry->second).get() &&
                    stage->outcome() == access.local(std::get<1>(entry->second)) &&
                    stage->read_source() == access.local(reader->second) &&
                    std::any_of(records->second.begin(),records->second.end(),[&](const auto &registered) { return access.local(registered.first) == stage; });
                // A shared cut can have a new visible publication and an
                // older one hidden by a healthy downstream Stage. Only the
                // authenticated retired Stage witnesses that old edge.
                const bool retired = multiple_domains && level > 0 && retired_publication(stage);
                nd::require(current_publication || retired,"native Result handoff lost its actual source publication");
                if (!retired) std::get<0>(entry->second).get()->assert_reader_current();
                sources.insert(b.exchange_id);
                const auto publication = &*stage->outcome();
                const bool fresh = !verified.count(publication);
                if (multiple_domains)nd::require(!visiting.count(b.exchange_id),"Result Hash DAG contains a cycle");
                // QueryStage is a leaf in the ordinary PP traversal. Follow
                // only its authenticated actual Shuffle child to discover
                // historical upstream dependencies, without republishing or
                // constructing Stages. The original native DAG owns retries.
                if (fresh) {
                    visiting.insert(b.exchange_id);
                    auto parents=visit(stage->shuffle()->child(),level+1);
                    if(multiple_domains)nd::require(parents==fields_.get<10>().at(b.producer_stage),
                        "Result Hash DAG changed an authenticated dependency edge");
                    visiting.erase(b.exchange_id);
                    verified.insert(publication);
                }
                return {b.exchange_id};
            }
            nd::require(!access.cast<const e::exchange::ShuffleExchangeLike>(node),
                "native Result recovery encountered an unmaterialized Shuffle");
            std::set<uint32_t> parents;
            for (auto child:node->children()) {
                const auto branch=visit(child,level);parents.insert(branch.begin(),branch.end());
            }
            return parents;
        };
        const auto roots=visit(result->plan(),0);
        nd::require(sources == required,"native Result handoff differs from its required source closure");
        if(multiple_domains || source_graph_)nd::require(roots==fields_.get<10>().at(fields_.get<9>().get()->plan().result_stage),
            "Result Hash DAG changed its actual root dependency frontier");
        result_reads_ = true;
        admitted_result_ = nullptr;
    }
    bool handles(uint32_t stage) const {
        const auto values = bindings();
        if (std::any_of(values.begin(),values.end(),[&](const auto &binding) { return binding.producer_stage == stage; })) return true;
        for (auto factory : archived_factories_.get<0>()) {
            const auto old = e::CurrentAccess::get().local(factory)->bindings();
            if (std::any_of(old.begin(),old.end(),[&](const auto &binding) { return binding.producer_stage == stage; })) return true;
        }
        return false;
    }
    std::vector<e::PlanningBorrow<const aq::ShuffleQueryStageExec>> invalidated_stages() const {
        nd::require(!closed_, "source registry is closed");
        auto access = e::CurrentAccess::get();
        std::vector<e::PlanningBorrow<const aq::ShuffleQueryStageExec>> result;
        // Renewal by one controller must not consume another controller's
        // recovery notification. Keep the actual old outcome witnesses for
        // this query; each controller tracks its own retired outcomes.
        for (auto stage : fields_.get<7>())
            if(required_source(binding(access.local(stage)->shuffle()).producer_stage))result.push_back(access.local(stage));
        return result;
    }
    nd::Generation &synchronize(nd::Runtime &runtime, uint32_t id) const {
        auto access = e::CurrentAccess::get(); const auto &entry = fields_.get<4>().at(id);
        const auto submission = std::get<0>(entry).get(); auto outcome = access.local(std::get<1>(entry));
        auto old = runtime.entries.find(id);
        if (old == runtime.entries.end() || old->second.submission != submission) {
            uint64_t previous = 0;
            if (old != runtime.entries.end()) {
                nd::require(old->second.submission->revoked() && old->second.submission->signal().ready(), "source runtime renewal requires settled revoked generation");
                previous = old->second.generation;
            }
            nd::Generation next;
            next.submission = submission; next.generation = previous;
            next.source = submission->selected_source();
            if (next.source) {
                nd::require(next.source->generation >= previous,"historical replay precedes its current native generation");
                next.generation = next.source->generation;
            }
            next.producer = aq::MaterializationProducerGuard::create(access, outcome);
            runtime.entries.insert_or_assign(id, std::move(next));
        }
        return runtime.entries.at(id);
    }
    void deliver(uint32_t id) const {
        auto access = e::CurrentAccess::get();
        const auto found = fields_.get<5>().find(id);
        std::exception_ptr first;
        if (found != fields_.get<5>().end()) for (const auto &record : found->second) {
            try { access.local(record.second)->deliver_ready(); }
            catch (...) { if (!first) first = std::current_exception(); }
        }
        if (first) std::rethrow_exception(first);
    }
    bool completed(nd::Runtime &runtime, uint32_t stage, const std::shared_ptr<const Materialization> &source) const {
        if (closed_) return false; // Never deliver a late event into a later action.
        nd::require(source && source->statistics.stage_id == stage, "source completion has foreign producer Stage");
        bool changed = false;
        for (const auto &b : bindings()) if (b.producer_stage == stage) {
            nd::authenticate_source(*fields_.get<9>().get(), b, *source, fields_.get<2>());
            nd::require(fields_.get<4>().count(b.exchange_id) && fields_.get<5>().count(b.exchange_id),
                "source controller must register its Stage/submission before native completion");
            auto &value = synchronize(runtime, b.exchange_id);
            if (source->generation < value.generation || (!value.source && source->generation == value.generation)) continue;
            if (value.source == source) continue; // Duplicate/invalidated old completion never re-delivers.
            if (result_reads_ || historical_.get<0>().count(b.exchange_id)) {
                // A live downstream Stage or Result has made this source
                // publication historical. Authenticate native replacement
                // metadata only; never reactivate its reader or refill it.
                nd::require(value.source && value.invalidated && source->generation > value.generation,
                    "native replacement requires an invalidated older selected generation");
                if (!result_reads_) value.submission->remember_historical_source(source);
                value.source = source; value.generation = source->generation; value.invalidated = false;
                changed = true;
                continue;
            }
            nd::require(!value.source && !value.invalidated && source->generation > value.generation,
                "source controller must renew its runtime and Stage for a new generation");
            settle_source(b,source,value.submission,value.producer);
            value.source = source; value.generation = source->generation;
            changed = true;
            deliver(b.exchange_id); // Enqueue only; controller owns publication.
        }
        return changed;
    }
    bool invalidated(nd::Runtime &runtime, const TaskIdentity &identity) const {
        if (closed_) return false;
        nd::require(identity.query_id == fields_.get<1>(), "source invalidation belongs to another query");
        bool changed = false;
        for (auto &entry : runtime.entries) {
            auto &value = synchronize(runtime,entry.first);
            if (value.source && std::find(value.source->statistics.selected.begin(), value.source->statistics.selected.end(), identity) != value.source->statistics.selected.end()) {
                if (value.invalidated) continue; // A late old notice cannot revoke the replacement runtime.
                value.invalidated = true; value.submission->revoke(); fields_.get<6>().insert(entry.first);
                changed = true;
                const auto values=bindings();
                const auto binding=std::find_if(values.begin(),values.end(),[&](const auto &b) { return b.exchange_id==entry.first; });
                if(binding!=values.end() && !required_source(binding->producer_stage))historical_.get<0>().insert(entry.first);
                const auto records = fields_.get<5>().find(entry.first);
                if (records != fields_.get<5>().end()) for (const auto &record : records->second) {
                    auto &retired = fields_.get<7>();
                    if (std::find(retired.begin(), retired.end(), record.first) == retired.end()) retired.push_back(record.first);
                }
            }
        }
        return changed;
    }
    std::optional<AdaptiveShuffleStatistics> statistics(nd::Runtime &runtime, std::shared_ptr<const Materialization> source, uint32_t port) const {
        if (closed_ || !source) return {};
        nd::require(!result_reads_,"source statistics are sealed after native Result read handoff");
        for (const auto &b : bindings()) if (b.producer_stage == source->statistics.stage_id && b.output_port == port) {
            nd::require(!historical_.get<0>().count(b.exchange_id),"historical source statistics are retired");
            nd::authenticate_source(*fields_.get<9>().get(), b, *source, fields_.get<2>());
            const auto found = runtime.entries.find(b.exchange_id);
            nd::require(found != runtime.entries.end() && !found->second.invalidated && found->second.source == source,
                "source statistics require the exact current authenticated materialization");
            const auto records = fields_.get<5>().find(b.exchange_id);
            if (records == fields_.get<5>().end() || records->second.empty()) return {};
            const auto stage = e::CurrentAccess::get().local(records->second.front().first);
            if (!stage->is_materialized()) return {}; // Reading statistics never publishes.
            auto stats = stage->map_stats();
            if (!stats) {
                nd::require(stage->runtime()->num_mappers(stage->shuffle()) == 0 && source->statistics.selected.empty(),
                    "nonempty source Stage has no actual MapStats");
                return AdaptiveShuffleStatistics{std::move(source),port,
                    std::make_shared<const std::vector<uint64_t>>(b.buckets,0)};
            }
            return AdaptiveShuffleStatistics{std::move(source),port,std::make_shared<const std::vector<uint64_t>>(stats->bytes_by_partition_id())};
        }
        return {};
    }
    void abort_before_observer(std::exception_ptr error) const {
        nd::require(!claimed_, "claimed source registry must close through its observer");
        nd::Runtime runtime;
        close(runtime,error);
    }
    void close(nd::Runtime &runtime, std::exception_ptr error) const {
        if (closed_) return;
        auto access = e::CurrentAccess::get();
        c::PlanningFailureHandle failure;
        if (error) failure = c::PlanningFailure::export_handle(access, capture_native_materialization_failure(access,error));
        closed_ = true; runtime.closed = true; admitted_result_ = nullptr;
        std::exception_ptr first;
        for (const auto &entry : fields_.get<4>()) {
            try {
                auto &value = synchronize(runtime,entry.first);
                if (!access.local(std::get<1>(entry.second))->ready()) {
                    if (error) value.producer.failure(failure); else value.producer.close();
                    deliver(entry.first);
                }
            } catch (...) { if (!first) first = std::current_exception(); }
            // Cleanup failure must not leave an old runtime usable.
            std::get<0>(entry.second).get()->revoke();
            if (auto found = runtime.entries.find(entry.first); found != runtime.entries.end()) found->second.source.reset();
        }
        runtime.definition.reset();
        if (first) std::rethrow_exception(first);
    }
private:
    mutable std::optional<Snapshot> revision_base_;
    mutable cppgc::Member<const aq::StageMaterializationSubmission> admitted_result_;
    void settle_source(const NativeShuffleQueryStageBinding &b,const std::shared_ptr<const Materialization> &source,
            const std::shared_ptr<nd::Submission> &submission,const aq::MaterializationProducerGuard &producer) const {
        auto stats = nd::selected_shuffle_statistics(b,*source);
        submission->statistics(std::move(stats.bytes),std::move(stats.rows),
            NativeShuffleMapSizes::create(*source,fields_.get<3>().at(b.exchange_id),b.output_port,static_cast<int32_t>(b.buckets)));
        if (fields_.get<8>().count(b.exchange_id)) submission->select_reader_source(source,fields_.get<3>().at(b.exchange_id),b.output_port);
        producer.success(aq::NativeMaterializationResult::from(c::qualify_native(stats.map_stats)));
    }
    mutable c::PlanningFields<std::set<uint32_t>> historical_{std::tuple<std::set<uint32_t>>{}};
    mutable c::PlanningFields<std::vector<cppgc::Member<const nd::Factory>>> archived_factories_{
        std::tuple<std::vector<cppgc::Member<const nd::Factory>>>{}};
    // Immutable per-version Result lineage, not readiness or output selection.
    mutable std::set<uint32_t> required_;
    mutable bool source_graph_ = false;
    mutable c::PlanningFields<Derived> derived_{std::tuple<Derived>{}};
    mutable c::PlanningFields<cppgc::Member<const nd::Factory>, std::string, std::string, Maps, Runtimes, Registrations, std::set<uint32_t>, RetiredStages, Readers, Snapshot, Parents> fields_;
    mutable c::PlanningFields<std::map<uint32_t,uint32_t>> coalesced_stages_{std::tuple<std::map<uint32_t,uint32_t>>{}}; // Consumer -> signed input Exchange.
    mutable bool claimed_ = false, closed_ = false, result_reads_ = false;
};
NativeSourceShuffleStageRegistry::GCArgs NativeSourceShuffleStageRegistry::prepare(e::PlanningOwnerAccess &access,
        std::shared_ptr<const ExecutionPlanSnapshot> definition, std::vector<NativeShuffleQueryStageBinding> bindings) {
    return {access.member(c::NodeFactory<State>::make(access,std::move(definition),bindings))};
}
NativeSourceShuffleStageRegistry::Ptr NativeSourceShuffleStageRegistry::create(e::PlanningOwnerAccess &access,
        std::shared_ptr<const ExecutionPlanSnapshot> definition, std::vector<NativeShuffleQueryStageBinding> bindings) {
    return c::NodeFactory<NativeSourceShuffleStageRegistry>::make(access,std::move(definition),std::move(bindings));
}
bool NativeSourceShuffleStageRegistry::has_admitted_intermediate_input(uint32_t exchange_id) const {
    return e::CurrentAccess::get().local(state_)->has_admitted_intermediate_input(exchange_id);
}
void NativeSourceShuffleStageRegistry::install_shuffle_revision(std::shared_ptr<const ExecutionPlanSnapshot> base,
        std::shared_ptr<const ExecutionPlanSnapshot> proposed,e::SparkPlan::Ptr exchange) const {
    e::CurrentAccess::get().local(state_)->install_shuffle_revision(std::move(base),std::move(proposed),exchange);
}
bool NativeSourceShuffleStageRegistry::admits_intermediate_read(e::PlanningBorrow<const aq::AQEShuffleReadExec> read) const {
    return e::CurrentAccess::get().local(state_)->admits_intermediate_read(read);
}
bool NativeSourceShuffleStageRegistry::has_admitted_shuffle(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const {
    return e::CurrentAccess::get().local(state_)->has_admitted_shuffle(exchange);
}
e::SparkPlan::Ptr NativeSourceShuffleStageRegistry::restore_admitted_shuffle(
        e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange,e::SparkPlan::Ptr child) const {
    return e::CurrentAccess::get().local(state_)->restore_admitted_shuffle(exchange,child);
}
void NativeSourceShuffleStageRegistry::confirm_terminal_coalescing(aq::StageMaterializationSubmission::Ptr record) const {
    e::CurrentAccess::get().local(state_)->confirm_terminal_coalescing(record);
}
void NativeSourceShuffleStageRegistry::handoff_result_reads(aq::StageMaterializationSubmission::Ptr record) const {
    e::CurrentAccess::get().local(state_)->handoff_result_reads(record);
}
NativeShuffleQueryStageBinding NativeSourceShuffleStageRegistry::binding_for(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const {
    return e::CurrentAccess::get().local(state_)->binding(exchange);
}
std::vector<NativeShuffleQueryStageBinding> NativeSourceShuffleStageRegistry::bindings() const {
    return e::CurrentAccess::get().local(state_)->bindings();
}
NativeSourceShuffleStageRegistry::Ptr NativeSourceShuffleStageRegistry::prepare_version(
        std::shared_ptr<const ExecutionPlanSnapshot> base, std::shared_ptr<const ExecutionPlanSnapshot> proposed,
        std::vector<NativeShuffleQueryStageBinding> bindings, const NativeJobCompilation &job) const {
    auto access = e::CurrentAccess::get();
    auto prepared = create(access,std::move(proposed),std::move(bindings));
    access.local(prepared->state_)->retain_from(access.local(state_),std::move(base),job);
    return prepared;
}
void NativeSourceShuffleStageRegistry::bind_compiled_aliases(
        const std::shared_ptr<const ExecutionPlanSnapshot> &base,
        const std::shared_ptr<const ExecutionPlanSnapshot> &definition,
        const std::vector<ReplanBinding> &witnesses) const {
    e::CurrentAccess::get().local(state_)->bind_compiled_aliases(base, definition, witnesses);
}
void NativeSourceShuffleStageRegistry::install_revision(std::shared_ptr<const ExecutionPlanSnapshot> base, Ptr prepared) const {
    auto access = e::CurrentAccess::get();
    nd::require(prepared && prepared != local_self<NativeSourceShuffleStageRegistry>(),"source registry requires a prepared version");
    access.local(prepared->state_)->claim_revision(access.local(state_),std::move(base));
    state_ = prepared->state_;
}
void NativeSourceShuffleStageRegistry::validate_replan_base(std::shared_ptr<const ExecutionPlanSnapshot> base) const {
    e::CurrentAccess::get().local(state_)->validate_replan_base(base);
}
std::vector<NativeSourceShuffleStageRegistry::ReplanBinding> NativeSourceShuffleStageRegistry::replan_bindings(
        std::shared_ptr<const ExecutionPlanSnapshot> base) const {
    return e::CurrentAccess::get().local(state_)->replan_bindings(base);
}
void NativeSourceShuffleStageRegistry::install_source_bindings(
        const std::shared_ptr<const ExecutionPlanSnapshot> &base,
        const std::shared_ptr<const ExecutionPlanSnapshot> &definition,
        const std::shared_ptr<const NativeJobCompilation> &job, bool replayed,
        const std::vector<uint32_t> &retained,
        const std::function<std::vector<ReplanBinding>(e::PlanningOwnerAccess &)> &bindings,
        const std::shared_ptr<const ExecutionPlanSnapshot> &installed) const {
    e::CurrentAccess::get().local(state_)->install_source_bindings(
        base, definition, job, replayed, retained, bindings, installed);
}
NativeShuffleQueryStageBinding NativeSourceShuffleStageRegistry::replan_input(
        e::PlanningBorrow<const aq::ShuffleQueryStageExec> stage,
        e::PlanningBorrow<const aq::AdaptiveExecutionContext> source_cache) const {
    return e::CurrentAccess::get().local(state_)->replan_input(stage,source_cache);
}
e::SparkPlan::Ptr NativeSourceShuffleStageRegistry::with_source_child(
        e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange,e::SparkPlan::Ptr child) const {
    return e::CurrentAccess::get().local(state_)->with_source_child(exchange,child);
}
NativeSourceShuffleStageRegistry::ShuffleRuntime NativeSourceShuffleStageRegistry::runtime_for(e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const {
    return e::CurrentAccess::get().local(state_)->runtime_for(exchange);
}
void NativeSourceShuffleStageRegistry::attach(aq::StageMaterializationSubmission::Ptr submission) const { e::CurrentAccess::get().local(state_)->attach(submission); }
void NativeSourceShuffleStageRegistry::preserve_historical_stage(e::PlanningBorrow<const aq::ShuffleQueryStageExec> stage,
        e::SparkPlan::Ptr current) const {
    e::CurrentAccess::get().local(state_)->preserve_historical_stage(stage,current);
}
std::vector<e::PlanningBorrow<const aq::ShuffleQueryStageExec>> NativeSourceShuffleStageRegistry::invalidated_stages() const {
    return e::CurrentAccess::get().local(state_)->invalidated_stages();
}
void NativeSourceShuffleStageRegistry::abort_before_observer(std::exception_ptr error) const {
    e::CurrentAccess::get().local(state_)->abort_before_observer(error);
}
void NativeSourceShuffleStageRegistry::Trace(cppgc::Visitor *v) const { PlanningHeapObject::Trace(v); v->Trace(state_); }
} // namespace lemo

namespace lemo::native_aqe_detail {
struct SourceObserverEnvelope {
    e::PlanningDispatcher owner;
    e::PlanningRoot<const NativeSourceShuffleStageRegistry> root;
    Runtime runtime;
    std::unique_ptr<AdaptiveMaterializationObserver> decision;
    bool decision_closed = false;
    bool owns_claim = false;
    bool in_callback = false;
    void claim() {
        owner.invoke([&](e::PlanningOwnerAccess &access) {
            access.local(access.borrow(root)->state_)->claim(*runtime.definition);
        });
        owns_claim = true;
    }
    void close(std::exception_ptr error) {
        if (!owns_claim) return;
        std::exception_ptr first;
        if (!runtime.closed) {
            try {
                owner.invoke([&](e::PlanningOwnerAccess &access) { access.local(access.borrow(root)->state_)->close(runtime,error); });
            } catch (...) {
                first = std::current_exception();
                if (!runtime.closed) runtime.close_failed = true;
            }
        }
        if (decision && !decision_closed) {
            decision_closed = true;
            try { decision->close(error ? error : first); }
            catch (...) { if (!first) first = std::current_exception(); }
        }
        if (first) std::rethrow_exception(first);
    }
    ~SourceObserverEnvelope() noexcept {
        if (!root || !owns_claim) return;
        if (runtime.close_failed) std::terminate();
        try { close({}); runtime.entries.clear(); root = {}; }
        catch (...) { std::terminate(); }
    }
};
class SourceOwnerObserver final : public AdaptiveMaterializationObserver {
    struct Turn {
        bool &active;
        explicit Turn(bool &value) : active(value) { require(!active,"source observer callback cannot reenter"); active = true; }
        ~Turn() { active = false; }
    };
public:
    explicit SourceOwnerObserver(std::shared_ptr<SourceObserverEnvelope> value) : envelope_(std::move(value)) {}
    bool source_controls_replanning() const noexcept override { return true; }
    bool source_revision_pending(uint32_t stage) override {
        Turn turn(envelope_->in_callback);
        require(!envelope_->runtime.closed,"source observer is closed");
        return envelope_->decision->source_revision_pending(stage);
    }
    bool validate_source_revision(std::shared_ptr<const ExecutionPlanSnapshot> base,
            std::shared_ptr<const ExecutionPlanSnapshot> proposed) override {
        Turn turn(envelope_->in_callback);
        require(!envelope_->runtime.closed,"source observer is closed");
        return envelope_->decision->validate_source_revision(std::move(base),std::move(proposed));
    }
    void completed(uint32_t stage, std::shared_ptr<const Materialization> source) override {
        Turn turn(envelope_->in_callback); bool changed = false;
        envelope_->owner.invoke([&](e::PlanningOwnerAccess &access) {
            auto state = access.local(access.borrow(envelope_->root)->state_);
            if (!envelope_->runtime.closed && !state->handles(stage)) {
                require(source && source->statistics.query_id == envelope_->runtime.definition->query() && source->statistics.stage_id == stage &&
                    std::any_of(envelope_->runtime.definition->plan().stages.begin(),envelope_->runtime.definition->plan().stages.end(),
                        [&](const auto &value) { return value.id == stage; }), "source completion has foreign query/Stage");
                changed = true; // Its own source adapter authenticates this other domain.
            } else changed = state->completed(envelope_->runtime,stage,source);
        });
        if (changed) envelope_->decision->completed(stage,std::move(source));
    }
    void invalidated(const TaskIdentity &identity, const std::string &reason) override {
        Turn turn(envelope_->in_callback); bool changed = false;
        envelope_->owner.invoke([&](e::PlanningOwnerAccess &access) {
            if (!envelope_->runtime.closed)
                changed = access.local(access.borrow(envelope_->root)->state_)->invalidated(envelope_->runtime,identity);
        });
        // The registry authenticates the current selected generation. A stale
        // or duplicate notice cannot withdraw a newer provisional source plan.
        if (changed) envelope_->decision->invalidated(identity,reason);
    }
    std::optional<AdaptiveShuffleStatistics> shuffle_statistics(std::shared_ptr<const Materialization> source,uint32_t port) override {
        Turn turn(envelope_->in_callback); std::optional<AdaptiveShuffleStatistics> result;
        envelope_->owner.invoke([&](e::PlanningOwnerAccess &access) {
            result = access.local(access.borrow(envelope_->root)->state_)->statistics(envelope_->runtime,std::move(source),port);
        });
        return result;
    }
    std::unique_ptr<SourceAdaptiveRevision> prepare_source_revision(std::shared_ptr<const ExecutionPlanSnapshot> base,uint32_t stage,uint32_t parallelism) override {
        Turn turn(envelope_->in_callback);
        require(!envelope_->runtime.closed,"source observer is closed");
        require(base && base->query() == envelope_->runtime.definition->query() && parallelism > 0 &&
            std::any_of(base->plan().stages.begin(),base->plan().stages.end(),[&](const auto &value) { return value.id == stage; }),
            "source decision request has a foreign query/Stage or invalid parallelism");
        return envelope_->decision->prepare_source_revision(std::move(base),stage,parallelism);
    }
    void finish_source_revision(std::shared_ptr<const ExecutionPlanSnapshot> base,
            std::shared_ptr<const ExecutionPlanSnapshot> proposed,bool installed) override {
        Turn turn(envelope_->in_callback);
        require(!envelope_->runtime.closed,"source observer is closed");
        require(base && proposed && base->query() == envelope_->runtime.definition->query() && proposed->query() == base->query(),
            "source decision outcome belongs to another query");
        envelope_->decision->finish_source_revision(std::move(base),std::move(proposed),installed);
    }
    void close(std::exception_ptr error) override { Turn turn(envelope_->in_callback); envelope_->close(error); }
private:
    std::shared_ptr<SourceObserverEnvelope> envelope_;
};
struct SourceFactoryEnvelope {
    e::PlanningDispatcher owner;
    e::PlanningRoot<const NativeSourceShuffleStageRegistry> registry;
    NativeMaterializationObserverFactory decision;
};
} // namespace lemo::native_aqe_detail
namespace lemo {
NativeMaterializationObserverFactory make_native_source_shuffle_query_stage_observer(e::PlanningOwnerAccess &access,
        NativeSourceShuffleStageRegistry::Ptr registry, NativeMaterializationObserverFactory decision_owner) {
    if (!registry || !decision_owner) throw std::invalid_argument("source observer requires actual registry and decision owner factory");
    auto source = std::make_shared<nd::SourceFactoryEnvelope>();
    source->owner = access.dispatcher(); source->registry = access.export_root(registry); source->decision = std::move(decision_owner);
    return [source](std::shared_ptr<const ExecutionPlanSnapshot> definition, std::shared_ptr<const AdaptiveControllerContext> context)
            -> std::unique_ptr<AdaptiveMaterializationObserver> {
        auto observer = std::make_shared<nd::SourceObserverEnvelope>();
        observer->owner = source->owner;
        observer->owner.invoke([&](e::PlanningOwnerAccess &access) { observer->root = access.export_root(access.borrow(source->registry)); });
        observer->runtime.definition = std::move(definition);
        if (!observer->runtime.definition) throw std::invalid_argument("source observer requires actual EP definition");
        try {
            observer->claim();
            observer->decision = source->decision(observer->runtime.definition,std::move(context));
            if (!observer->decision || !observer->decision->source_controls_replanning())
                throw std::invalid_argument("source observer cannot substitute a legacy or absent decision owner");
            return std::make_unique<nd::SourceOwnerObserver>(observer);
        } catch (...) {
            auto original = std::current_exception();
            try { observer->close(original); } catch (...) { /* Preserve actual construction failure. */ }
            std::rethrow_exception(original);
        }
    };
}
} // namespace lemo
