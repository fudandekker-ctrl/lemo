#pragma once
// Private observer implementation contracts; never include from public adapters.
#include "lemo/cli/native_aqe_observer.hpp"
#include "lemo/cli/native_aqe_shuffle_read.hpp"
#include "lemo/cli/native_shuffle_map_sizes.hpp"
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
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
void require(bool value, const char *message);
void add(uint64_t &sum, uint64_t value);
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
        const std::string &original_sha = {});
struct SelectedShuffleStatistics {
    c::BigInt bytes, rows;
    aq::NativeMaterializationMapStats map_stats;
};
SelectedShuffleStatistics selected_shuffle_statistics(const Binding &, const Materialization &);
} // namespace lemo::native_aqe_detail
