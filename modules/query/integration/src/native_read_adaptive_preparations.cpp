#include "lemo/common/startup_trace.hpp"
#include "native_read_adaptive_preparations.hpp"
#include "range_compilation_reuse.hpp"
#include "lemo/cli/detail/native_rdd_lowering.hpp"
#include "lemo/cli/planning_request_context.hpp"
#include "lemo/cli/native_materialization_failure.hpp"
#include "lemo/cli/native_result_action.hpp"
#include "lemo/cli/native_shuffle_map_sizes.hpp"
#include "lemo/execution/adaptive/aqe_shuffle_read_exec.hpp"
#include "lemo/execution/adaptive/plan_adaptive_subqueries.hpp"
#include "lemo/execution/adaptive/invalid_aqe_plan_exception.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/native_preparations.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/subquery.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
#include "lemo/cli/native_aqe_task_plan.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/execution/scalar_subquery.hpp"
#include "lemo/execution/reused_subquery_exec.hpp"
#include "lemo/execution/window/window_exec_base.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/execution/exchange/broadcast_exchange_exec.hpp"
#include "lemo/execution/adaptive/query_stage_id_generator.hpp"
#include <map>
#include <thread>
#include <set>
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/native_planning/compilation_identity.hpp"
#include "lemo/query/native_job.hpp"
#include "lemo/plan/capacity.hpp"
#include "lemo/plan/shuffle_read_layout.hpp"
#include "lemo/master/coordinator.hpp"
#include "lemo/master/disk_cache_generation.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include <algorithm>
#include <mutex>
#include "lemo/common/log_record.hpp"

namespace lemo {
namespace e = execution;
namespace a = execution::adaptive;
namespace c = catalyst;
namespace {
void require_prepared(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
bool same_output(const e::SparkPlan::Attributes &left, const e::SparkPlan::Attributes &right) {
    return left.size() == right.size() && std::equal(left.begin(), left.end(), right.begin(),
        [](const auto &l, const auto &r) { return l->fast_equals(*r); });
}
bool ordinary_round_robin(e::SparkPlan::Ptr plan) {
    auto access = e::CurrentAccess::get();
    const auto exchange = access.cast<const e::exchange::ShuffleExchangeExec>(plan);
    return exchange && exchange->shuffle_origin() == e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_NONE &&
        bool(access.cast<const c::RoundRobinPartitioning>(exchange->output_partitioning()));
}
bool keyed_rebalance(e::SparkPlan::Ptr plan) {
    auto access = e::CurrentAccess::get();
    const auto exchange = access.cast<const e::exchange::ShuffleExchangeExec>(plan);
    return exchange && exchange->shuffle_origin() == e::exchange::ShuffleOrigin::REBALANCE_PARTITIONS_BY_COL &&
        bool(access.cast<const c::HashPartitioning>(exchange->output_partitioning()));
}
bool hash_exchange(e::PlanningOwnerAccess &access,e::SparkPlan::Ptr plan) {
    const auto exchange=access.cast<const e::exchange::ShuffleExchangeExec>(plan);
    return exchange && access.cast<const c::HashPartitioning>(exchange->output_partitioning());
}
e::SparkPlan::Ptr fresh_hash_input(e::PlanningOwnerAccess &access,e::SparkPlan::Ptr plan) {
    if (!hash_exchange(access,plan)) return {};
    return terminal_row_local_input(access,plan->children().front());
}
bool prepared_scalar_subqueries(e::SparkPlan::Ptr plan, a::PlanAdaptiveSubqueries::SubqueryMap &subqueries) {
    auto access=e::CurrentAccess::get();
    auto terminal=terminal_row_local_input(access,plan);
    auto source=terminal;
    if (const auto read=access.cast<const a::AQEShuffleReadExec>(source)) source=read->child();
    if (const auto stage=access.cast<const a::ShuffleQueryStageExec>(source)) source=stage->shuffle();
    const bool terminal_shuffle=ordinary_round_robin(source) || hash_exchange(access,source);
    std::set<const e::SparkPlan *> local;
    if (terminal_shuffle) for (auto node=plan;node!=terminal;node=node->children().front()) local.insert(&*node);
    bool supported=true;
    plan->foreach([&](const auto &node) {
        for (const auto &expr : node->expressions()) expr->foreach([&](const auto &value) {
            const auto subquery=access.cast<const e::ExecSubqueryExpression>(value);
            if (!subquery) return;
            const auto scalar=access.cast<const e::ScalarSubquery>(value);
            const auto reused=access.cast<const e::ReusedSubqueryExec>(subquery->plan());
            const auto child=access.cast<const e::SubqueryExec>(reused ? reused->child() : e::SparkPlan::Ptr(subquery->plan()));
            if (!local.count(&*node) || !scalar || !child || child->max_num_rows()!=std::optional<int32_t>(2) ||
                    child->output().size()!=1) {
                supported=false;
                return;
            }
            const auto inserted=subqueries.emplace(scalar->expr_id().id,child->child());
            if (!inserted.second && !inserted.first->second->fast_equals(*child->child())) supported=false;
        });
    });
    return supported;
}
bool terminal_rectangular_read(e::PlanningBorrow<const a::AQEShuffleReadExec> read) {
    auto access = e::CurrentAccess::get();
    const auto stage = access.cast<const a::ShuffleQueryStageExec>(read->child());
    if (!stage || !stage->is_materialized() || !read->output_ordering().empty() ||
            !(ordinary_round_robin(stage->shuffle()) ||
                (read->has_skewed_partition() && !read->is_local_read() && keyed_rebalance(stage->shuffle())))) return false;
    const auto maps = stage->runtime()->num_mappers(stage->shuffle());
    const auto reducers = stage->runtime()->num_partitions(stage->shuffle());
    const auto source = access.cast<const NativeShuffledPlanningRDD>(stage->read_source());
    if (maps <= 0 || reducers <= 1 || !source || source->parent()->get_num_partitions() != maps ||
            source->handle()->num_partitions() != reducers || !same_output(read->output(), source->region()->output()))
        return false;
    const auto &specs = read->partition_specs();
    if (specs.empty()) return false;
    std::vector<ShuffleReadRectangle> ranges;
    ranges.reserve(specs.size());
    for (const auto &spec : specs) {
        // Coverage is a property of the selected coordinates, independent
        // of the source rule that supplied each immutable spec.
        const auto range = e::shuffle_partition_range(*spec, maps, reducers);
        if (range.first_map == range.end_map || range.first_reducer == range.end_reducer) return false;
        ranges.push_back({uint32_t(range.first_map),uint32_t(range.end_map),
            uint32_t(range.first_reducer),uint32_t(range.end_reducer)});
    }
    return complete_shuffle_read_layout(uint32_t(maps),uint32_t(reducers),ranges);
}
e::PlanningRDD::Ptr read_with_output(e::PlanningOwnerAccess &access,
        e::PlanningBorrow<const a::AQEShuffleReadExec> read,
        e::PlanningBorrow<const NativeShuffledPlanningRDD> source) {
    if (same_output(read->output(), source->region()->output()))
        return c::NodeFactory<NativeShuffledPlanningRDD>::make(access, read, source);
    const auto stage = access.cast<const a::ShuffleQueryStageExec>(read->child());
    require_prepared(bool(stage), "prepared read lost its actual Shuffle Stage");
    const auto actual = source->region()->output(), visible = read->output();
    require_prepared(actual.size() == visible.size(), "prepared reuse changed output width");
    const auto original = stage->new_reuse_instance(stage->id(), actual);
    const auto normalized = c::NodeFactory<a::AQEShuffleReadExec>::make(access, original, read->partition_specs());
    const auto input = c::NodeFactory<NativeShuffledPlanningRDD>::make(access, normalized, source);
    e::ProjectExec::NamedList values;
    for (size_t i = 0; i < actual.size(); ++i) {
        require_prepared(actual[i]->data_type().EqualsIncludingCollation(visible[i]->data_type()) &&
            c::same_type_annotations(actual[i]->type_annotations(), visible[i]->type_annotations()) &&
            (!actual[i]->nullable() || visible[i]->nullable()), "prepared reuse changed positional type/nullability");
        if (actual[i]->fast_equals(*visible[i])) values.push_back(actual[i]);
        else values.push_back(c::NodeFactory<c::Alias>::make(access, actual[i]->with_nullability(visible[i]->nullable()), visible[i]->name(), visible[i]->expr_id(),
            visible[i]->qualifier(), std::optional<c::Metadata>(visible[i]->metadata())));
    }
    const auto project = c::NodeFactory<e::ProjectExec>::make(access, std::move(values), normalized);
    const auto session = e::QueryExecutionSession::active_session();
    require_prepared(session && session->native_rdd_backend(), "prepared reuse requires its actual native Session");
    return session->native_rdd_backend()->project(project, input);
}
// Runtime facts and weak identity only. No managed plan, producer lease,
// execution callback, selected output cache or cancellation authority.
class PreparedRuntime final : public a::ShuffleExchangeRuntime, public a::BroadcastExchangeRuntime {
public:
    static std::shared_ptr<PreparedRuntime> create(e::PlanningObjectIdentity key, int32_t shuffle, int32_t maps, int32_t reducers) {
        auto result = std::shared_ptr<PreparedRuntime>(new PreparedRuntime(std::move(key), shuffle, maps, reducers));
        result->issued_ = result; return result;
    }
    static bool is_issued(const std::shared_ptr<PreparedRuntime> &value) {
        if (!value) return false;
        const auto issued = value->issued_.lock();
        return issued.get() == value.get() && !issued.owner_before(value) && !value.owner_before(issued);
    }
    a::NativeMaterializationSignal signal() const override { return signal_; }
    a::NativeMaterializationSignal submit_shuffle_job(const ShufflePtr &exchange) override { check(exchange); return signal_; }
    a::NativeMaterializationSignal submit_broadcast_job(const BroadcastPtr &exchange) override { check(exchange); return signal_; }
    void cancel_shuffle_job(const ShufflePtr &exchange, const std::string &) override { check(exchange); cancelled_ = true; }
    void cancel_broadcast_job(const BroadcastPtr &exchange, const std::string &) override { check(exchange); cancelled_ = true; }
    bool cancelled() const { return cancelled_; }
    c::Statistics runtime_statistics(const ShufflePtr &exchange) const override { check(exchange); return statistics(); }
    c::Statistics runtime_statistics(const BroadcastPtr &exchange) const override { check(exchange); return statistics(); }
    int32_t shuffle_id(const ShufflePtr &exchange) const override { check(exchange); return shuffle_; }
    int32_t num_mappers(const ShufflePtr &exchange) const override { check(exchange); return maps_; }
    int32_t num_partitions(const ShufflePtr &exchange) const override { check(exchange); return reducers_; }
    std::vector<int64_t> map_sizes_for_reduce_id(const ShufflePtr &exchange, int32_t shuffle, int32_t reducer) const override {
        check(exchange); require_prepared(shuffle == shuffle_, "prepared map sizes use another Shuffle");
        return map_sizes_ ? map_sizes_->for_reducer(reducer) : std::vector<int64_t>(maps_, -1);
    }
    e::PlanningRDD::Ptr get_shuffle_rdd(const ShufflePtr &exchange, const e::PartitionSpecs &specs,
            e::PlanningRDD::Ptr lineage, e::SparkPlan::Ptr physical) override {
        check(exchange);
        auto access = e::CurrentAccess::get();
        const auto source = access.cast<const NativeShuffledPlanningRDD>(lineage);
        if (const auto stage = access.cast<const a::ShuffleQueryStageExec>(physical)) {
            require_prepared(specs.empty() && source && stage->shuffle() == exchange &&
                stage->read_source() == lineage && exchange->execute() == lineage &&
                source->handle()->shuffle_id() == shuffle_ && source->handle()->num_partitions() == reducers_ &&
                source->parent()->get_num_partitions() == maps_, "ordinary prepared read lost its original lineage");
            const auto actual = source->region()->output(), visible = stage->output();
            if (same_output(actual, visible)) return source;
            require_prepared(actual.size() == visible.size(), "ordinary prepared reuse changed output width");
            e::ProjectExec::NamedList values;
            for (size_t i = 0; i < actual.size(); ++i) {
                require_prepared(actual[i]->data_type().EqualsIncludingCollation(visible[i]->data_type()) &&
                    c::same_type_annotations(actual[i]->type_annotations(), visible[i]->type_annotations()) &&
                    (!actual[i]->nullable() || visible[i]->nullable()), "ordinary prepared reuse changed positional type/nullability");
                values.push_back(c::NodeFactory<c::Alias>::make(access,
                    actual[i]->with_nullability(visible[i]->nullable()), visible[i]->name(), visible[i]->expr_id(),
                    visible[i]->qualifier(), std::optional<c::Metadata>(visible[i]->metadata())));
            }
            const auto project = c::NodeFactory<e::ProjectExec>::make(access, std::move(values), source->region());
            const auto session = e::QueryExecutionSession::active_session();
            require_prepared(session && session->native_rdd_backend(), "ordinary prepared reuse requires its actual native Session");
            return session->native_rdd_backend()->project(project, source);
        }
        const auto read = access.cast<const a::AQEShuffleReadExec>(physical);
        require_prepared(ready_ && source && read && read->partition_specs() == specs &&
            source->handle()->shuffle_id() == shuffle_ && source->handle()->num_partitions() == reducers_ &&
            source->parent()->get_num_partitions() == maps_, "prepared read differs from its native lowering");
        return read_with_output(access, read, source);
    }
    a::NativeMaterializationResult publish(const Materialization &source, const std::vector<uint32_t> &maps, uint32_t port,
            std::optional<e::NativeBroadcastPayload> broadcast) {
        require_prepared(!ready_ && !cancelled_, "prepared runtime already completed or cancelled");
        require_prepared(broadcast.has_value() == (shuffle_ < 0), "prepared completion has the wrong Exchange payload");
        if (maps.empty()) {
            ready_ = true;
            if (broadcast) return a::NativeMaterializationResult::from(c::qualify_native(std::move(*broadcast)));
            return a::NativeMaterializationResult::from(c::qualify_native(a::NativeMaterializationMapStats::null()));
        }
        c::BigInt bytes = 0, rows = 0;
        std::vector<uint64_t> sizes;
        for (int32_t bucket = 0; bucket < reducers_; ++bucket) {
            const auto &part = source.statistics.port_partitions.at({port, uint32_t(bucket)});
            bytes += part.stored_bytes; rows += part.rows; sizes.push_back(part.stored_bytes);
        }
        bytes_ = std::move(bytes); rows_ = std::move(rows);
        if (shuffle_ >= 0) map_sizes_ = NativeShuffleMapSizes::create(source, maps, port, reducers_);
        ready_ = true;
        if (broadcast) return a::NativeMaterializationResult::from(c::qualify_native(std::move(*broadcast)));
        const auto stats = a::NativeMaterializationMapStats::create(shuffle_, std::move(sizes));
        return a::NativeMaterializationResult::from(c::qualify_native(stats));
    }
private:
    PreparedRuntime(e::PlanningObjectIdentity key, int32_t shuffle, int32_t maps, int32_t reducers)
        : key_(std::move(key)), shuffle_(shuffle), maps_(maps), reducers_(reducers), signal_(a::NativeMaterializationSignal::create()) {}
    void check(e::SparkPlan::Ptr exchange) const {
        require_prepared(e::CurrentAccess::get().matches_identity(key_, exchange), "foreign prepared Exchange runtime");
    }
    c::Statistics statistics() const {
        require_prepared(ready_, "prepared statistics requested before completion");
        return c::Statistics(bytes_, rows_, {}, true);
    }
    e::PlanningObjectIdentity key_;
    int32_t shuffle_, maps_, reducers_;
    a::NativeMaterializationSignal signal_;
    std::weak_ptr<PreparedRuntime> issued_;
    std::optional<NativeShuffleMapSizes> map_sizes_;
    c::BigInt bytes_ = 0, rows_ = 0;
    bool ready_ = false, cancelled_ = false;
};
} // namespace

// A sealed compile-local action value. Capture creates the callbacks from the
// original native RDDs; no managed graph, Root, lease or arbitrary caller
// callback can be supplied to this constructor.
class NativePreparedExchangeData final {
    friend class NativeReadPreparedServices;
public:
    static bool is_issued(const std::shared_ptr<NativePreparedExchangeData> &value) {
        if (!value) return false;
        const auto issued = value->issued_.lock();
        return issued.get() == value.get() && !issued.owner_before(value) && !value.owner_before(issued);
    }
private:
    explicit NativePreparedExchangeData(std::shared_ptr<PreparedRuntime> runtime) : runtime_(std::move(runtime)) {}
    void bind(const CompiledQuery &query, uint32_t target, uint32_t port) {
        require_prepared(!validation_ && query.native_job && query.validation && !query.adaptive && !query.preparation &&
            !query.lifecycle && !query.result_action_factory && !query.subquery_preparation &&
            query.native_job->action == NativeJobCompilation::Action::ExchangePreparation &&
            !query.native_job->make_result_observer &&
            std::count(query.native_job->preparation_stages.begin(), query.native_job->preparation_stages.end(), target) == 1,
            "prepared action requires its exact Exchange target without a Result observer");
        validation_ = query.validation;
        target_ = target;
        port_ = port;
        for (const auto &stage : query.stages) if (stage.id == target) {
            for (const auto &task : stage.tasks) maps_.push_back(task.id);
        }
    }
    bool taken_ = false;
    std::optional<CompiledQuery> query_;
    std::shared_ptr<const ExecutionPlanValidation> validation_;
    uint32_t target_ = 0, port_ = 0;
    std::vector<uint32_t> maps_;
    std::shared_ptr<PreparedRuntime> runtime_;
    std::weak_ptr<NativePreparedExchangeData> issued_;
};
class NativePreparedCacheData final {
public:
    static auto create(std::optional<CompiledQuery> query, std::shared_ptr<DiskCacheGeneration> generation) {
        require_prepared(bool(query)==bool(generation) &&
            (!query || (query->cache_preparation && query->native_job && query->validation &&
            !query->adaptive && !query->preparation && !query->lifecycle && !query->result_action_factory &&
            !query->subquery_preparation)), "cache preparation retained an unqualified execution owner");
        auto data = std::shared_ptr<NativePreparedCacheData>(
            new NativePreparedCacheData(std::move(query),std::move(generation)));
        data->issued_ = data;
        return data;
    }
    static bool is_issued(const std::shared_ptr<NativePreparedCacheData> &data) {
        return data && data->issued_.lock() == data;
    }
    std::optional<CompiledQuery> query;
    const std::shared_ptr<DiskCacheGeneration> generation;
private:
    NativePreparedCacheData(std::optional<CompiledQuery> action, std::shared_ptr<DiskCacheGeneration> target)
        : query(std::move(action)), generation(std::move(target)) {}
    std::weak_ptr<NativePreparedCacheData> issued_;
};
} // namespace lemo

namespace lemo::catalyst {
template<> struct NativeQualification<std::shared_ptr<NativePreparedCacheData>> {
    static std::shared_ptr<NativePreparedCacheData> prepare(std::shared_ptr<NativePreparedCacheData> value) {
        validate(value);
        return value;
    }
    static void validate(const std::shared_ptr<NativePreparedCacheData> &value) {
        if (!NativePreparedCacheData::is_issued(value)) throw std::invalid_argument("foreign cache preparation");
    }
};
template<> struct NativeQualification<std::shared_ptr<PreparedRuntime>> {
    static std::shared_ptr<PreparedRuntime> prepare(std::shared_ptr<PreparedRuntime> value) { validate(value); return value; }
    static void validate(const std::shared_ptr<PreparedRuntime> &value) {
        if (!PreparedRuntime::is_issued(value)) throw std::invalid_argument("foreign prepared runtime");
    }
};
template<> struct NativeQualification<std::shared_ptr<NativePreparedExchangeData>> {
    static std::shared_ptr<NativePreparedExchangeData> prepare(std::shared_ptr<NativePreparedExchangeData> value) { validate(value); return value; }
    static void validate(const std::shared_ptr<NativePreparedExchangeData> &value) {
        if (!NativePreparedExchangeData::is_issued(value)) throw std::invalid_argument("foreign prepared action value");
    }
};
} // namespace lemo::catalyst

namespace lemo {
struct NativeReadPreparedServices::State final : e::PlanningHeapObject {
    struct Entry {
        cppgc::Member<const e::SparkPlan> exchange;
        cppgc::Member<const NativeShuffledPlanningRDD> reader;
        c::QualifiedNative<std::shared_ptr<NativePreparedExchangeData>> data;
        cppgc::Member<const a::MaterializationOutcome> outcome;
        std::vector<cppgc::Member<const a::StageMaterializationSubmission>> submissions;
        void Trace(cppgc::Visitor *visitor) const {
            visitor->Trace(exchange); visitor->Trace(reader); visitor->Trace(outcome);
            for (const auto &submission : submissions) visitor->Trace(submission);
        }
    };
    struct CacheEntry {
        cppgc::Member<const e::PlanningRDD> rdd;
        cppgc::Member<const a::MaterializationOutcome> outcome;
        std::vector<cppgc::Member<const a::StageMaterializationSubmission>> submissions;
        c::QualifiedNative<std::shared_ptr<NativePreparedCacheData>> data;
        bool taken = false;
        void deliver(e::PlanningOwnerAccess &access) const {
            std::exception_ptr enqueue_error;
            for (const auto &record : submissions) {
                const auto target = access.local(record);
                try { target->deliver_ready(); } catch (...) {
                    if (!target->delivered() && !enqueue_error) enqueue_error = std::current_exception();
                }
            }
            if (enqueue_error) std::rethrow_exception(enqueue_error);
        }
        void Trace(cppgc::Visitor *visitor) const {
            visitor->Trace(rdd);
            visitor->Trace(outcome);
            for (const auto &submission : submissions) visitor->Trace(submission);
        }
    };
    using Fields = std::tuple<cppgc::Member<const NativeReadSession>, cppgc::Member<const e::QueryExecution>,
        cppgc::Member<const NativeSparkPlanRDDBackend>, c::QualifiedNative<std::shared_ptr<NativeJobStageIds>>,
        cppgc::Member<const a::PlanAdaptiveSubqueries>>;
    using GCArgs = Fields;
    friend struct c::NodeFactory<State>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, NativeReadSession::Ptr session,
            e::QueryExecution::Ptr query, e::SparkPlan::Ptr plan,
            e::PlanningBorrow<const NativeSparkPlanRDDBackend> backend, std::shared_ptr<NativeJobStageIds> ids) {
        require_prepared(session && query && backend && query->session() == session, "prepared services have foreign query owners");
        ids->bind_context(backend->spark_context());
        a::PlanAdaptiveSubqueries::SubqueryMap subqueries;
        require_prepared(prepared_scalar_subqueries(plan,subqueries),
            "prepared services require actual bounded terminal scalar subqueries");
        auto rule = c::NodeFactory<a::PlanAdaptiveSubqueries>::make(access,std::move(subqueries),session);
        return {access.member(session), access.member(query), access.member(backend), c::qualify_native(std::move(ids)), access.member(rule)};
    }
public:
    State(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
    NativeReadSession::Ptr session() const { return e::CurrentAccess::get().local(fields_.get<0>()); }
    e::QueryExecution::Ptr query() const { return e::CurrentAccess::get().local(fields_.get<1>()); }
    e::PlanningBorrow<const NativeSparkPlanRDDBackend> backend() const { return e::CurrentAccess::get().local(fields_.get<2>()); }
    const std::shared_ptr<NativeJobStageIds> &ids() const { return fields_.get<3>().get(); }
    const CacheEntry &cache_entry(e::PlanningOwnerAccess &access, const NativePreparedCacheJob &job) const {
        const auto submission = access.borrow(job.submission);
        for (const auto &entry : cache_entries_)
            if (!entry.submissions.empty() && access.local(entry.submissions.front())==submission) {
                require_prepared(entry.taken && !job.settled && job.generation==entry.data.get()->generation,
                    "cache preparation settlement requires its own generation and submission");
                return entry;
            }
        throw std::invalid_argument("cache preparation settlement has no owner submission");
    }
    a::MaterializationOutcome::Ptr outcome(e::PlanningOwnerAccess &access, a::NativeMaterializationSignal signal) const {
        c::PlanningFailure::Ptr closed;
        try { throw std::runtime_error("native preparation source closed before completion"); }
        catch (...) { closed = c::PlanningFailure::capture_current(access); }
        return a::MaterializationOutcome::from_signal(access, std::move(signal), closed);
    }
    const Entry *find(e::PlanningOwnerAccess &access, e::SparkPlan::Ptr exchange) const {
        for (const auto &entry : entries_) if (access.local(entry.exchange) == exchange) return &entry;
        return nullptr;
    }
    const Entry &shuffle(e::PlanningOwnerAccess &access, e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const {
        if (const auto previous = find(access, exchange)) return *previous;
        auto active = session()->activate_query();
        exchange->bind_rdd_backend(backend());
        const auto reader = access.cast<const NativeShuffledPlanningRDD>(exchange->execute());
        if (!reader || (!reader->hash_binding() && !reader->range_binding() &&
                !access.cast<const c::SinglePartition>(reader->routing_partitioning()) &&
                !ordinary_round_robin(exchange)))
            throw e::UnsupportedQueryExecutionPath("prepared source requires Single, ordinary Hash, RoundRobin or completed Range reader");
        auto runtime = PreparedRuntime::create(access.identity_key(exchange), reader->handle()->shuffle_id(),
            reader->parent()->get_num_partitions(), reader->handle()->num_partitions());
        auto data = std::shared_ptr<NativePreparedExchangeData>(new NativePreparedExchangeData(std::move(runtime)));
        data->issued_ = data;
        entries_.push_back({access.member(e::SparkPlan::Ptr(exchange)), access.member(reader), c::qualify_native(data),
            access.member(outcome(access, data->runtime_->signal())), {}});
        const auto actual = access.cast<const e::exchange::ShuffleExchangeExec>(exchange);
        // Defer ordinary automatic Hash writers until the controller has submitted
        // the complete round. All other origins retain their individual actions.
        if (!reader->hash_binding() || !actual || actual->shuffle_origin() != e::exchange::ShuffleOrigin::ENSURE_REQUIREMENTS)
            lower_shuffles(access, {&entries_.back()});
        return entries_.back();
    }
    bool lower_shuffles(e::PlanningOwnerAccess &access, const std::vector<const Entry *> &batch) const {
        auto active = session()->activate_query();
        StartupTrace timing("master", "spark_read.lower_prepared_shuffle");
        e::SparkPlan::Children children;
        std::vector<e::PlanningRDD::Ptr> branches;
        std::vector<uint32_t> cuts;
        for (const auto *entry : batch) {
            const auto reader = access.local(entry->reader);
            const auto one = c::NodeFactory<c::Literal>::make(access, duckdb::Value::INTEGER(1));
            const auto value = c::NodeFactory<c::Alias>::make(access, one, "__exchange_preparation_schema");
            const auto project = c::NodeFactory<e::ProjectExec>::make(access, e::ProjectExec::NamedList{value}, reader->region());
            children.push_back(project);
            branches.push_back(backend()->project(project, reader));
            cuts.push_back(ids()->exchange(reader->handle()->shuffle_id()));
        }
        // This Result is only a lineage description. Even a replay without the
        // preparation action sees constant columns, never aggregate carriers.
        const auto lower = [&] {
            auto root = branches.front();
            if (batch.size() > 1) {
                const auto united = c::NodeFactory<e::UnionExec>::make(access, children);
                root = backend()->union_all(united, std::move(branches));
            }
            auto sql = c::NodeFactory<e::SQLPlanningRDD>::make(access, root, *session()->sql_conf());
            return lower_native_exchange_preparation(sql, {physical::PlanId(native_physical::compilation_identity()), 0},
                physical::SessionId(native_physical::compilation_identity()), {}, access.dispatcher(), ids().get(),
                &exchange_compilation_);
        };
        // Only the optional combined shape may be declined. Individual
        // lowering, cancellation, binding and receipt errors always propagate.
        std::optional<CompiledQuery> candidate;
        if (batch.size() == 1) candidate.emplace(lower());
        else {
            try { candidate.emplace(lower()); }
            catch (const PlanCapacityExceeded &) { return false; }
            catch (const NativePartitionProofUnavailable &) { return false; }
            catch (const physical::InvalidPhysicalPlan &) { return false; }
            catch (const e::UnsupportedNativePreparation &) { return false; }
            catch (const e::UnsupportedQueryExecutionPath &) { return false; }
        }
        auto &action = *candidate;
        require_prepared(action.native_job && action.native_job->action == NativeJobCompilation::Action::Result &&
            action.native_job->definition == action.validation && action.native_job->preparation_stages.empty(),
            "prepared Shuffle lost its native Result definition");
        auto native = std::make_shared<NativeJobCompilation>(*action.native_job);
        native->action = NativeJobCompilation::Action::ExchangePreparation;
        std::vector<uint32_t> ports;
        for (auto cut : cuts) {
            const auto before = ports.size();
            for (const auto &stage : action.stages) for (const auto &output : stage.exchanges) if (output.id == cut) {
                if (batch.size() > 1 && (stage.exchanges.size() != 1 || output.kind != ExchangeKind::Hash)) return false;
                native->preparation_stages.push_back(stage.id);
                ports.push_back(output.port);
            }
            require_prepared(ports.size() == before + 1, "prepared Shuffle has no unique native writer");
        }
        if (batch.size() > 1) {
            // Every non-target producer must be the exact, already materialized
            // definition of an earlier turn in this SQL Stage namespace.
            std::set<uint32_t> ready;
            for (const auto &entry : entries_) {
                if (entry.data.get()->taken_ && !entry.submissions.empty() &&
                        access.local(entry.submissions.front())->stage()->is_materialized())
                    ready.insert(entry.data.get()->target_);
            }
            std::set<uint32_t> roots(native->preparation_stages.begin(), native->preparation_stages.end());
            if (roots.size() != batch.size()) return false;
            std::map<int32_t, uint32_t> execution_ids;
            for (const auto &stage : native->stages) execution_ids.emplace(stage.id, stage.execution_stage);
            for (const auto &stage : native->stages) {
                if (stage.id == native->result_stage) {
                    std::set<uint32_t> direct;
                    for (auto parent : stage.parents) direct.insert(execution_ids.at(parent));
                    if (direct != roots || stage.parents.size() != batch.size()) return false;
                    continue;
                }
                if (roots.count(stage.execution_stage)) {
                    if (ready.count(stage.execution_stage) || !stage.shuffle_id || stage.broadcast) return false;
                } else if (!ready.count(stage.execution_stage)) return false;
                for (auto parent : stage.parents)
                    if (!ready.count(execution_ids.at(parent))) return false;
            }
        }
        action.native_job = native;
        for (size_t i = 0; i < batch.size(); ++i)
            batch[i]->data.get()->bind(action, native->preparation_stages[i], ports[i]);
        batch.front()->data.get()->query_ = std::move(action);
        return true;
    }
    const Entry &broadcast(e::PlanningOwnerAccess &access, e::PlanningBorrow<const e::exchange::BroadcastExchangeLike> exchange) const {
        if (const auto previous = find(access, exchange)) return *previous;
        auto active = session()->activate_query();
        const auto actual = access.cast<const e::exchange::BroadcastExchangeExec>(exchange);
        require_prepared(bool(actual), "prepared broadcast requires its actual native Exchange");
        actual->bind_rdd_backend(backend());
        const auto parent = access.cast<const NativeBatchPlanningRDD>(actual->child()->execute());
        require_prepared(bool(parent), "prepared broadcast lost its actual child RDD");
        auto result = parent;
        std::optional<StorageSchema> result_storage;
        if (parent->region()->output().empty()) {
            const auto layout=prepare_native_rdd_output_layout(parent);
            const auto schema=layout->storage_schema();
            require_prepared(layout->row_carrier_ordinal()==std::optional<uint32_t>(0) && schema.size()==1,
                "prepared broadcast requires the original zero-column row carrier");
            // This temporary Result becomes the Broadcast writer below.
            // Its private column preserves the complete row domain.
            const auto one=c::NodeFactory<c::Literal>::make(access,duckdb::Value::BIGINT(1));
            const auto witness=c::NodeFactory<c::Alias>::make(access,one,schema[0].name);
            const auto project=c::NodeFactory<e::ProjectExec>::make(access,e::ProjectExec::NamedList{witness},parent->region());
            result=access.cast<const NativeBatchPlanningRDD>(backend()->project(project,parent));
            result_storage=schema;
            require_prepared(result && prepare_native_rdd_output_schema(*result,result_storage)==schema,
                "prepared broadcast changed the zero-column row carrier schema");
        }
        auto sql = c::NodeFactory<e::SQLPlanningRDD>::make(access, result, *session()->sql_conf());
        const auto broadcast_output=result->region()->output();
        const bool native_hugeint=std::any_of(broadcast_output.begin(),broadcast_output.end(),[](const auto &field) {
            return field->data_type().EqualsIncludingCollation(duckdb::LogicalType::HUGEINT);
        });
        auto lowered = [&] {
            StartupTrace timing("master", "spark_read.lower_prepared_broadcast");
            return lower_native_exchange_preparation(sql, {physical::PlanId(native_physical::compilation_identity()), 0},
                physical::SessionId(native_physical::compilation_identity()), result_storage, access.dispatcher(), ids().get(),
                &exchange_compilation_, native_hugeint ? NativeRDDResultPurpose::PreparedBroadcastHugeint : NativeRDDResultPurpose::Public);
        }();
        const auto previous_validation = lowered.validation;
        CompiledQuery action(std::move(lowered));
        auto target = std::find_if(action.stages.begin(), action.stages.end(), [&](const auto &stage) { return stage.id == action.result_stage; });
        require_prepared(target != action.stages.end() && target->exchanges.empty() && !target->table_output,
            "prepared broadcast child has another output action");
        const auto cut = ids()->broadcast_exchange(parent->id());
        target->exchanges.emplace_back(cut, action.result_port, ExchangeKind::Broadcast, 1, 0);
        const auto previous = target->id;
        target->id = ids()->producer({}, *target, {parent->id()}); action.result_stage = target->id;
        PlanValidationReuse reuse;
        validate_plan_reusing(action, previous_validation, action.validation, reuse);
        auto native = std::make_shared<NativeJobCompilation>(*action.native_job);
        native->definition = action.validation;
        native->action = NativeJobCompilation::Action::ExchangePreparation;
        native->preparation_stages = {target->id};
        for (auto &stage : native->stages) if (stage.id == native->result_stage) {
            require_prepared(stage.execution_stage == previous, "prepared build changed its original Result provenance");
            stage.execution_stage = target->id; stage.exchange = cut; stage.broadcast = true;
        }
        action.native_job = std::move(native);
        auto runtime = PreparedRuntime::create(access.identity_key(exchange), -1, parent->get_num_partitions(), 1);
        const auto target_id = target->id;
        const auto result_port = action.result_port;
        auto data = std::shared_ptr<NativePreparedExchangeData>(new NativePreparedExchangeData(runtime));
        data->bind(action, target_id, result_port);
        data->query_ = std::move(action);
        data->issued_ = data;
        entries_.push_back({access.member(e::SparkPlan::Ptr(exchange)), {}, c::qualify_native(data),
            access.member(outcome(access, runtime->signal())), {}});
        return entries_.back();
    }
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor); fields_.Trace(visitor);
        exchange_compilation_.Trace(visitor);
        for (const auto &entry : entries_) entry.Trace(visitor);
        for (const auto &entry : cache_entries_) entry.Trace(visitor);
        visitor->Trace(result_outcome_); visitor->Trace(result_submission_);
    }
    mutable catalyst::PlanningFields<cppgc::Member<const NativeReadSession>, cppgc::Member<const e::QueryExecution>,
        cppgc::Member<const NativeSparkPlanRDDBackend>, c::QualifiedNative<std::shared_ptr<NativeJobStageIds>>,
        cppgc::Member<const a::PlanAdaptiveSubqueries>> fields_;
    mutable native_rdd_execution_detail::RangeCompilationReuse exchange_compilation_{
        native_rdd_execution_detail::RangeCompilationReuse::Scope::PreparedExchange};
    mutable std::vector<Entry> entries_;
    mutable std::vector<CacheEntry> cache_entries_;
    mutable cppgc::Member<const a::MaterializationOutcome> result_outcome_;
    mutable cppgc::Member<const a::StageMaterializationSubmission> result_submission_;
    mutable std::string execution_query_;
    mutable int32_t parallelism_ = 0;
    mutable bool result_taken_ = false;
};
} // namespace lemo

namespace lemo {
namespace {
bool supports_independent_pruning_keys(e::SparkPlan::Ptr plan) {
    auto access = e::CurrentAccess::get();
    const auto group = access.cast<const c::Aggregate>(plan->logical_link());
    if (!group || group->grouping_expressions().size() != 1 || group->aggregate_expressions().size() != 1 ||
            plan->output().size() != 1 || plan->output().front()->data_type() != duckdb::LogicalType::BIGINT)
        return false;
    const auto key = group->grouping_expressions().front();
    const auto alias = access.cast<const c::Alias>(group->aggregate_expressions().front());
    const auto grouping_alias = access.cast<const c::Alias>(key);
    if (!alias || !alias->child()->semantic_equals(*(grouping_alias ? grouping_alias->child() : key)))
        return false;
    size_t exchanges = 0;
    bool unsupported = plan->exists([&](const auto &node) {
        if (!access.cast<const e::exchange::Exchange>(node)) return false;
        ++exchanges;
        const auto shuffle = access.cast<const e::exchange::ShuffleExchangeExec>(node);
        return !shuffle || (!access.cast<const c::HashPartitioning>(shuffle->output_partitioning()) &&
            !access.cast<const c::SinglePartition>(shuffle->output_partitioning()));
    });
    return !unsupported && exchanges <= 1;
}
}
NativeReadPreparedServices::GCArgs NativeReadPreparedServices::prepare(e::PlanningOwnerAccess &access,
        NativeReadSession::Ptr session, e::QueryExecution::Ptr query, e::SparkPlan::Ptr plan,
        e::PlanningBorrow<const NativeSparkPlanRDDBackend> backend, std::shared_ptr<NativeJobStageIds> ids,
        bool independent_pruning) {
    require_prepared(session && query && plan && ids, "prepared AQE requires its query and Stage namespace");
    if (independent_pruning) {
        if (!supports_independent_pruning_keys(plan))
            throw e::UnsupportedQueryExecutionPath("independent pruning requires a single native BIGINT grouping key");
    } else {
        require_prepared(supports_native_read_preparation_aqe(plan,session->cache_runtime(),
            session->sql_conf()->adaptive_force_apply()), "query is outside the prepared AQE domain");
    }
    return {access.member(c::NodeFactory<State>::make(access, session, query, plan, backend, std::move(ids)))};
}
native_rdd_execution_detail::RangeCompilationReuse &NativeReadPreparedServices::compilation_reuse() const {
    return e::CurrentAccess::get().local(state_)->exchange_compilation_;
}
std::string NativeReadPreparedServices::execution_query() const { return e::CurrentAccess::get().local(state_)->execution_query_; }
int32_t NativeReadPreparedServices::runtime_default_parallelism() const {
    const auto state = e::CurrentAccess::get().local(state_);
    // Before the first publication there are no usable MapStats. The empty
    // scheduler snapshot has the same minimum of one as TaskSchedulerQuery.
    return state->parallelism_ ? state->parallelism_ : 1;
}
NativeAdaptivePlanServices::Rules NativeReadPreparedServices::preprocessing_rules(a::AdaptiveExecutionContext::Ptr context) const {
    auto access = e::CurrentAccess::get(); const auto state = access.local(state_);
    require_prepared(context && context->session() == state->session() && context->query_execution() == state->query(),
        "prepared preprocessing belongs to another query");
    return {access.local(state->fields_.get<4>())};
}
bool NativeReadPreparedServices::supports_prepared_reads(e::SparkPlan::Ptr plan) const {
    auto access = e::CurrentAccess::get(); bool supported = true;
    const auto terminal_input=terminal_row_local_input(access,plan);
    const auto fresh_input=fresh_hash_input(access,terminal_input);
    plan->foreach([&](const auto &node) {
        const auto read = access.cast<const a::AQEShuffleReadExec>(node);
        if (!read) return;
        if (read->is_local_read() || read->has_skewed_partition()) {
            supported = supported && (read == terminal_input || read == fresh_input) && terminal_rectangular_read(read);
            return;
        }
        const auto stage = access.cast<const a::ShuffleQueryStageExec>(read->child());
        if (!stage) { supported = false; return; }
        int32_t end = 0;
        const auto reducers = stage->runtime()->num_partitions(stage->shuffle());
        for (const auto &spec : read->partition_specs()) {
            const auto *interval = dynamic_cast<const e::CoalescedPartitionSpec *>(spec.get());
            if (!interval || interval->start_reducer_index != end || interval->end_reducer_index <= end ||
                    interval->end_reducer_index > reducers) { supported = false; return; }
            end = interval->end_reducer_index;
        }
        // The native publication contract currently supports ordinary bucket
        // coordinates or one independently proved complete-input reader. A
        // multi-group layout needs its own declared output-domain proof.
        const bool ordinary=read->partition_specs().size()==size_t(reducers) &&
            std::all_of(read->partition_specs().begin(),read->partition_specs().end(),[](const auto &spec) {
                const auto *interval=dynamic_cast<const e::CoalescedPartitionSpec *>(spec.get());
                return interval && interval->end_reducer_index==interval->start_reducer_index+1;
            });
        supported = supported && end == reducers && (ordinary || read->partition_specs().size()==1);
    });
    return supported;
}
void NativeReadPreparedServices::validate_prepared_candidate(e::SparkPlan::Ptr plan) const {
    (void)validated_task_plan(plan);
}
e::SparkPlan::Ptr NativeReadPreparedServices::validated_task_plan(e::SparkPlan::Ptr plan) const {
    auto access = e::CurrentAccess::get(); const auto state = access.local(state_);
    require_prepared(bool(plan), "prepared AQE candidate is null");
    if (!supports_prepared_reads(plan)) throw a::InvalidAQEPlanException("native prepared read arrangement is unsupported", plan);
    a::PlanAdaptiveSubqueries::SubqueryMap subqueries;
    if (!prepared_scalar_subqueries(plan,subqueries))
        throw a::InvalidAQEPlanException("native prepared scalar subquery moved below its terminal domain",plan);
    plan->foreach([&](const auto &node) {
        const auto stage = access.cast<const a::QueryStageExec>(node);
        if (!stage) return;
        if (const auto cache = access.cast<const a::TableCacheQueryStageExec>(stage)) {
            require_prepared(cache->is_materialized() &&
                (cache->in_memory_table_scan()->is_materialized() ||
                 std::any_of(state->cache_entries_.begin(),state->cache_entries_.end(),[&](const auto &entry) {
                    return std::any_of(entry.submissions.begin(),entry.submissions.end(),[&](const auto &submission) {
                        return access.local(submission)->stage()==cache;
                    });
                 })), "prepared candidate imported an unmaterialized cache Stage");
            return;
        }
        require_prepared(std::any_of(state->entries_.begin(), state->entries_.end(), [&](const auto &entry) {
            return access.local(entry.outcome)->signal().same_source(stage->outcome()->signal());
        }), "prepared candidate imported a foreign source Stage");
    });
    try {
        const auto options = state->session()->native_batch_preparation_options();
        require_prepared(bool(options), "prepared AQE lost its native preparation profile");
        const auto task = native_adaptive_task_plan(access, plan);
        e::validate_native_batch_preparation_output(task, *options);
        return task;
    } catch (const e::UnsupportedNativePreparation &error) {
        throw a::InvalidAQEPlanException(error.what(), plan);
    }
}
e::SparkPlan::Ptr NativeReadPreparedServices::post_stage_creation(e::SparkPlan::Ptr plan, bool columnar) const {
    require_prepared(!columnar, "prepared AQE uses the native row-mode source contract");
    const auto task = validated_task_plan(plan);
    require_prepared(task == plan || e::exchange::ValidateRequirements::validate(*plan),
        "prepared source violates distribution or ordering");
    return plan;
}
NativeAdaptivePlanServices::ShuffleRuntime NativeReadPreparedServices::shuffle_runtime(
        e::PlanningBorrow<const e::exchange::ShuffleExchangeLike> exchange) const {
    auto access = e::CurrentAccess::get(); const auto state = access.local(state_);
    const auto &entry = state->shuffle(access, exchange);
    return {a::NativeShuffleRuntime::make(c::qualify_native(entry.data.get()->runtime_)),
        access.local(entry.outcome), access.local(entry.reader)};
}
NativeAdaptivePlanServices::BroadcastRuntime NativeReadPreparedServices::broadcast_runtime(
        e::PlanningBorrow<const e::exchange::BroadcastExchangeLike> exchange) const {
    auto access = e::CurrentAccess::get(); const auto state = access.local(state_);
    const auto &entry = state->broadcast(access, exchange);
    return {a::NativeBroadcastRuntime::make(c::qualify_native(entry.data.get()->runtime_)), access.local(entry.outcome)};
}
bool NativeReadPreparedServices::range_preparation_required(e::SparkPlan::Ptr plan) const {
    auto access = e::CurrentAccess::get();
    const auto exchange = access.cast<const e::exchange::ShuffleExchangeExec>(plan);
    return exchange && access.cast<const c::RangePartitioning>(exchange->output_partitioning()) &&
        !access.local(state_)->backend()->range_shuffle(exchange);
}
void NativeReadPreparedServices::register_non_shuffle_submission(a::StageMaterializationSubmission::Ptr submission) const {
    register_submission(submission);
}
void NativeReadPreparedServices::register_submission(a::StageMaterializationSubmission::Ptr submission) const {
    auto access = e::CurrentAccess::get(); const auto state = access.local(state_);
    require_prepared(bool(submission), "prepared source has no actual submission");
    if (access.cast<const a::ResultQueryStageExec>(submission->stage())) {
        require_prepared(state->result_outcome_ && !state->result_submission_ &&
            access.local(state->result_outcome_)->signal().same_source(submission->outcome()->signal()),
            "prepared Result submission differs from its handler");
        state->result_submission_ = access.member(submission); return;
    }
    if (access.cast<const a::TableCacheQueryStageExec>(submission->stage())) {
        for (auto &entry : state->cache_entries_) if (access.local(entry.outcome)==submission->outcome()) {
            entry.submissions.push_back(access.member(submission));
            return;
        }
        throw std::invalid_argument("cache preparation submission has no source RDD");
    }
    for (auto &entry : state->entries_) if (access.local(entry.outcome)->signal().same_source(submission->stage()->outcome()->signal())) {
        entry.submissions.push_back(access.member(submission));
        if (access.local(entry.outcome)->ready()) submission->deliver_ready();
        return;
    }
    throw std::invalid_argument("prepared submission has no native lowering witness");
}
a::TableCacheQueryStageExec::Handler NativeReadPreparedServices::table_cache_materialization_handler() const {
    auto access = e::CurrentAccess::get();
    const auto state = access.local(state_);
    const auto runtime = state->session()->cache_runtime();
    if (!runtime || !runtime->supports_disk_fill()) return {};
    using Capture = std::tuple<e::PlanningBorrow<const State>>;
    return a::TableCacheQueryStageExec::Handler::make(access,Capture{state},
        [](e::PlanningOwnerAccess &access,const Capture &capture,a::TableCacheQueryStageExec::ScanPtr scan,
                e::PlanningRDD::Ptr rdd,std::vector<int32_t> partitions) {
            const auto state = std::get<0>(capture);
            for (const auto &entry : state->cache_entries_)
                if (access.local(entry.rdd)==rdd) return a::MaterializationFuture(access.local(entry.outcome));
            auto generation = state->session()->cache_runtime()->disk_generation(rdd);
            std::optional<CompiledQuery> query;
            if (generation)
                query.emplace(lower_native_cache_fill(scan,rdd,partitions,*state->session()->sql_conf(),
                    {physical::PlanId(native_physical::compilation_identity()),0},
                    physical::SessionId(native_physical::compilation_identity()),state->ids().get()));
            auto data = NativePreparedCacheData::create(std::move(query),std::move(generation));
            const auto outcome = state->outcome(access,a::NativeMaterializationSignal::create());
            state->cache_entries_.push_back({access.member(rdd),access.member(outcome),{},c::qualify_native(data)});
            return a::MaterializationFuture(outcome);
        });
}
std::vector<NativePreparedCacheJob> NativeReadPreparedServices::take_cache_jobs(e::PlanningOwnerAccess &access) const {
    const auto state = access.local(state_);
    std::vector<NativePreparedCacheJob> jobs;
    for (auto &entry : state->cache_entries_) {
        const auto &data = entry.data.get();
        if (entry.taken || entry.submissions.empty()) continue;
        auto root = access.export_root(access.local(entry.submissions.front()));
        auto producer = a::MaterializationProducerGuard::create(access,access.local(entry.outcome));
        jobs.push_back({std::move(data->query),data->generation,std::move(root),std::move(producer)});
        data->query.reset();
        entry.taken = true;
    }
    return jobs;
}
bool NativeReadPreparedServices::completed_cache(e::PlanningOwnerAccess &access, NativePreparedCacheJob &job) const {
    const auto state = access.local(state_);
    auto active = state->session()->activate_query();
    const auto &entry = state->cache_entry(access,job);
    require_prepared(job.published && job.generation,"cache completion requires published data");
    if (!job.generation->statistics()) return false;
    if (!state->session()->cache_runtime()->disk_fill_completed(access.local(entry.rdd),*job.generation))
        return false;
    job.producer.success(a::TableCacheQueryStageExec::completed_materialization_result());
    job.settled = true;
    entry.deliver(access);
    return true;
}
void NativeReadPreparedServices::failed_cache(e::PlanningOwnerAccess &access, NativePreparedCacheJob &job,
        c::PlanningFailureHandle failure) const {
    const auto state = access.local(state_);
    auto active = state->session()->activate_query();
    const auto &entry = state->cache_entry(access,job);
    if (failure) job.producer.failure(std::move(failure));
    else job.producer.close();
    job.settled = true;
    entry.deliver(access);
}
std::vector<NativePreparedExchangeJob> NativeReadPreparedServices::take_jobs(e::PlanningOwnerAccess &access) const {
    const auto state = access.local(state_);
    std::vector<const State::Entry *> pending;
    for (const auto &entry : state->entries_) {
        const auto &data = entry.data.get();
        if (data->taken_ || entry.submissions.empty()) continue;
        if (data->runtime_->cancelled()) throw Cancelled();
        pending.push_back(&entry);
    }
    std::vector<NativePreparedExchangeJob> result;
    const auto take = [&](const std::vector<const State::Entry *> &batch) {
        auto &action = batch.front()->data.get()->query_;
        require_prepared(bool(action), "prepared Exchange lost its lowered action");
        auto targets = action->native_job->preparation_stages;
        result.push_back({std::move(*action), std::move(targets), {}});
        action.reset();
        for (const auto *entry : batch) {
            const auto &data = entry->data.get();
            auto producer = a::MaterializationProducerGuard::create(access, access.local(entry->outcome));
            result.back().owners.push_back({data, access.export_root(access.local(entry->submissions.front())), std::move(producer)});
            data->taken_ = true;
        }
    };
    // The Union result must fit both the child limit and the plan header. Mixed turns,
    // explicit repartitions and duplicate dependencies stay on the serial path.
    const auto independent_candidates = [&] {
        if (pending.size() < 2 || pending.size() > 128) return false;
        std::set<int32_t> dependencies;
        uint64_t partitions = 0;
        for (const auto *entry : pending) {
            if (entry->data.get()->validation_) return false;
            const auto reader = access.local(entry->reader);
            if (!reader || !reader->hash_binding() ||
                    !dependencies.insert(reader->handle()->shuffle_id()).second) return false;
            partitions += reader->get_num_partitions();
            if (!fits_plan_partition_limit(partitions)) return false;
        }
        return true;
    };
    if (independent_candidates() && state->lower_shuffles(access, pending)) {
        take(pending);
        return result;
    }
    for (const auto *entry : pending) {
        if (!entry->data.get()->validation_) state->lower_shuffles(access, {entry});
        take({entry});
    }
    return result;
}
void NativeReadPreparedServices::completed(e::PlanningOwnerAccess &access, NativePreparedExchangeJob &job,
        const PreparedExchangeOutputs &receipt) const {
    const auto state = access.local(state_);
    require_prepared(!job.owners.empty() && receipt.definition &&
        execution_plan_matches_validation(receipt.definition->plan(), job.owners.front().source->validation_) &&
        receipt.outputs.size() == job.owners.size() &&
        receipt.default_parallelism > 0 && receipt.default_parallelism <= uint32_t(INT32_MAX),
        "prepared completion differs from its actual native action");
    require_prepared(state->execution_query_.empty() || state->execution_query_ == receipt.definition->query(),
        "prepared actions crossed SQL execution domains");
    // Receipts are sorted by execution Stage, not by submission. Check the
    // entire domain before settling any individual materialization.
    std::map<uint32_t, const Materialization *> selected;
    for (const auto &output : receipt.outputs) {
        require_prepared(output && output->generation && output->statistics.query_id == receipt.definition->query() &&
            output->statistics.plan_sha256 == receipt.definition->sha256() &&
            selected.emplace(output->statistics.stage_id, output.get()).second,
            "prepared completion differs from its actual native action");
    }
    for (const auto &owner : job.owners)
        require_prepared(owner.source->validation_ == job.owners.front().source->validation_ &&
            selected.count(owner.source->target_), "prepared completion differs from its actual native action");
    state->execution_query_ = receipt.definition->query();
    state->parallelism_ = int32_t(receipt.default_parallelism);
    for (auto &owner : job.owners) {
        const auto &data = owner.source;
        std::optional<e::NativeBroadcastPayload> broadcast;
        const auto submission = access.borrow(owner.submission);
        if (const auto stage = access.cast<const a::BroadcastQueryStageExec>(submission->stage())) {
            auto active = state->session()->activate_query();
            broadcast = stage->broadcast()->execute_broadcast_payload();
        }
        const auto value = data->runtime_->publish(*selected.at(data->target_), data->maps_, data->port_, std::move(broadcast));
        owner.producer.success(value);
        owner.settled = true;
        const auto entry = std::find_if(state->entries_.begin(), state->entries_.end(),
            [&](const auto &entry) { return entry.data.get() == data; });
        require_prepared(entry != state->entries_.end(), "prepared completion lost its owner record");
        for (const auto &record : entry->submissions) access.local(record)->deliver_ready();
    }
}
a::ResultQueryStageExec::Handler NativeReadPreparedServices::result_handler() const {
    auto access = e::CurrentAccess::get();
    using Capture = std::tuple<e::PlanningBorrow<const State>>;
    return a::ResultQueryStageExec::Handler::make(access, Capture{access.local(state_)},
        [](e::PlanningOwnerAccess &access, const Capture &capture, e::SparkPlan::Ptr) {
            const auto state = std::get<0>(capture);
            require_prepared(!state->result_outcome_, "prepared Result handler submitted twice");
            const auto result = state->outcome(access, a::NativeMaterializationSignal::create());
            state->result_outcome_ = access.member(result);
            return a::MaterializationFuture(result);
        });
}
NativePreparedResultJob NativeReadPreparedServices::take_result(e::PlanningOwnerAccess &access) const {
    const auto state = access.local(state_);
    require_prepared(state->result_submission_ && state->result_outcome_ && !state->result_taken_,
        "prepared Result has no unique source submission");
    auto producer = a::MaterializationProducerGuard::create(access, access.local(state->result_outcome_));
    state->result_taken_ = true;
    return {access.export_root(access.local(state->result_submission_)), std::move(producer)};
}
void NativeReadPreparedServices::close(e::PlanningOwnerAccess &access, std::exception_ptr error) const {
    const auto state = access.local(state_);
    auto active = state->session()->activate_query();
    c::PlanningFailureHandle failure;
    if (error) {
        try { failure = c::PlanningFailure::export_handle(access,capture_native_materialization_failure(access,error)); }
        catch (...) { /* Use the built-in source-closed failure for settlement. */ }
    }
    const auto settle = [&](a::MaterializationOutcome::Ptr outcome) {
        if (!outcome || outcome->ready()) return;
        auto producer = a::MaterializationProducerGuard::create(access, outcome);
        if (failure) producer.failure(failure);
        else producer.close();
    };
    for (const auto &entry : state->entries_) if (!entry.data.get()->taken_) settle(access.local(entry.outcome));
    std::exception_ptr delivery_error;
    for (const auto &entry : state->cache_entries_) {
        if (!entry.taken) settle(access.local(entry.outcome));
        if (access.local(entry.outcome)->ready()) {
            try { entry.deliver(access); } catch (...) {
                if (!delivery_error) delivery_error = std::current_exception();
            }
        }
    }
    if (!state->result_taken_) settle(access.local(state->result_outcome_));
    if (delivery_error) std::rethrow_exception(delivery_error);
}
void NativeReadPreparedServices::Trace(cppgc::Visitor *visitor) const {
    NativeAdaptivePlanServices::Trace(visitor); visitor->Trace(state_);
}
} // namespace lemo

namespace lemo {
bool supports_native_read_preparation_aqe(e::SparkPlan::Ptr plan, e::columnar::CacheRuntime::Ptr cache_runtime,
        bool force_apply) {
    auto access = e::CurrentAccess::get();
    bool has_range = false, supported = bool(plan);
    const auto terminal_input=terminal_row_local_input(access,plan);
    const bool root_rebalance = ordinary_round_robin(terminal_input) || keyed_rebalance(terminal_input);
    const auto writer_input=fresh_hash_input(access,terminal_input);
    const bool feeds_hash_writer=ordinary_round_robin(writer_input) || keyed_rebalance(writer_input);
    size_t exchanges = 0;
    bool adaptive_cache = false, has_cache = false;
    std::vector<std::string> rejected;
    const auto reject = [&](std::string reason) {
        supported = false;
        if (std::find(rejected.begin(),rejected.end(),reason)==rejected.end()) rejected.push_back(std::move(reason));
    };
    if (!plan) return false;
    a::PlanAdaptiveSubqueries::SubqueryMap subqueries;
    if (!prepared_scalar_subqueries(plan,subqueries)) reject("execution-subquery");
    const bool terminal_hash_scalars = !subqueries.empty() && hash_exchange(access,terminal_input);
    plan->foreach([&](const auto &node) {
        if (const auto scan = access.cast<const e::columnar::InMemoryTableScanExec>(node)) {
            has_cache = true;
            const auto builder = scan->relation()->cache_builder();
            if (!cache_runtime || !cache_runtime->supports_disk_fill() ||
                    builder->runtime()!=cache_runtime || !builder->uses_disk_fill())
                reject("cache runtime unavailable");
            adaptive_cache |= bool(access.cast<const a::AdaptiveSparkPlanExec>(scan->relation()->cached_plan()));
        }
        if (access.cast<const e::CollectedSubqueryExec>(node) || access.cast<const e::window::WindowExecBase>(node) ||
                access.cast<const e::CollectLimitExec>(node) || access.cast<const e::CollectTailExec>(node) ||
                access.cast<const e::TakeOrderedAndProjectExec>(node)) reject(node->node_name());
        exchanges += bool(access.cast<const e::exchange::Exchange>(node));
        if (const auto exchange = access.cast<const e::exchange::ShuffleExchangeExec>(node)) {
            const auto partitioning = exchange->output_partitioning();
            has_range |= bool(access.cast<const c::RangePartitioning>(partitioning));
            if (!access.cast<const c::RangePartitioning>(partitioning) &&
                !access.cast<const c::HashPartitioning>(partitioning) &&
                !access.cast<const c::SinglePartition>(partitioning) &&
                !(root_rebalance && node == terminal_input) &&
                !(feeds_hash_writer && node == writer_input)) reject("other Shuffle partitioning");
        }
    });
    capture_log([&] {
        std::string reasons;
        for (const auto &reason:rejected) { if (!reasons.empty()) reasons+=","; reasons+=reason; }
        LogRecord record("master", "native_read", "INFO", "source_preparation_aqe_shape");
        record.field("has_range",has_range).field("supported",supported).field("rejected",reasons);
        emit_log(std::clog,std::move(record));
    });
    return supported && ((root_rebalance || terminal_hash_scalars) ? exchanges == 1 : feeds_hash_writer ? exchanges == 2 :
        has_range || (exchanges == 0 && (adaptive_cache || (force_apply && has_cache))));
}
namespace {
struct PreparedResultInputs {
    PreparedResultInputs(e::PlanningOwnerAccess &access,NativeAdaptiveSparkPlanExec::NativePtr controller,
            NativeReadPreparedServices::Ptr services,NativeReadSession::Ptr session,
            std::shared_ptr<const NativeJobCompilation> compilation,PlanningRequestContext request)
        : owner(access.dispatcher()),controller(access.export_root(controller)),services(access.export_root(services)),
          session(access.export_root(session)),compilation(std::move(compilation)),request(std::move(request)),query(services->execution_query()) {}
    e::PlanningDispatcher owner;
    e::PlanningRoot<const NativeAdaptiveSparkPlanExec> controller;
    e::PlanningRoot<const NativeReadPreparedServices> services;
    e::PlanningRoot<const NativeReadSession> session;
    std::shared_ptr<const NativeJobCompilation> compilation;
    PlanningRequestContext request;
    const std::string query;
    std::mutex mutex;
    bool used = false;
};
class PreparedResultAction final : public ResultAction {
public:
    explicit PreparedResultAction(std::shared_ptr<PreparedResultInputs> inputs) : inputs_(std::move(inputs)) {}
    DeliveredQueryResult execute(NetworkCoordinator &coordinator, QueryExecutionDefinition definition, QueryResultDelivery delivery) override {
        const auto input = inputs_;
        std::thread::id thread;
        input->owner.invoke([&](e::PlanningOwnerAccess &) { thread = std::this_thread::get_id(); });
        require_prepared(thread != std::this_thread::get_id(), "prepared Result cannot block its planning owner");
        std::lock_guard<std::mutex> lock(input->mutex);
        require_prepared(!input->used, "prepared Result action has already been consumed");
        input->used = true;
        require_prepared(definition.plan && definition.plan->query() == coordinator.query_id() &&
            (input->query.empty() || input->query==coordinator.query_id()) &&
            definition.native_job == input->compilation && !definition.result_action_factory &&
            execution_plan_matches_validation(definition.plan->plan(), input->compilation->definition),
            "prepared Result action differs from its actual lowering");
        NativePreparedResultJob result;
        bool settled = false;
        const char *phase = "admit";
        const auto turn = [&](const auto &fn) {
            input->owner.invoke([&](e::PlanningOwnerAccess &access) {
                auto captured = input->request.activate_captured();
                auto active = access.borrow(input->session)->activate_query(); fn(access);
            });
        };
        try {
            turn([&](e::PlanningOwnerAccess &access) {
                const auto controller = access.borrow(input->controller);
                controller->resolve_result_admission(true);
                result = access.borrow(input->services)->take_result(access);
            });
            auto captured = input->request.activate_captured();
            // All source Stage choices are now frozen in this native lowering.
            // The original DAG remains the only owner of missing-output recovery.
            definition.adaptive_controller.reset();
            phase = "execute";
            auto value = execute_native_result_handler(coordinator, std::move(definition), delivery, input->owner);
            phase = "publish";
            result.producer.success(value); settled = true;
            phase = "complete";
            turn([&](e::PlanningOwnerAccess &access) {
                access.borrow(result.submission)->deliver_ready();
                const auto controller = access.borrow(input->controller);
                const auto progress = controller->advance_final_plan_update();
                require_prepared(progress.result && progress.result->same_instance(value) && controller->is_final_plan(),
                    "prepared Result did not complete its original AQE action");
            });
            return value.get<NativeResultHandlerValue>().result();
        } catch (...) {
            const auto error = std::current_exception();
            capture_log([&] {
                LogRecord record("master", "native_read", "ERROR", "prepared_result_failure");
                record.field("phase", phase).field("query_id", coordinator.query_id());
                emit_log(std::clog, std::move(record));
            });
            try { turn([&](e::PlanningOwnerAccess &access) {
                if (result.submission && !settled) {
                    result.producer.failure(c::PlanningFailure::export_handle(access, capture_native_materialization_failure(access, error)));
                    try { access.borrow(result.submission)->deliver_ready(); } catch (...) {}
                }
                access.borrow(input->services)->close(access, error);
            }); } catch (...) { /* Preserve the actual Result/cancellation failure. */ }
            std::rethrow_exception(error);
        }
    }
private:
    std::shared_ptr<PreparedResultInputs> inputs_;
};
class PreparedResultFactory final : public ResultActionFactory {
public:
    explicit PreparedResultFactory(std::shared_ptr<PreparedResultInputs> inputs) : inputs_(std::move(inputs)) {}
    std::unique_ptr<ResultAction> create() const override { return std::make_unique<PreparedResultAction>(inputs_); }
private:
    std::shared_ptr<PreparedResultInputs> inputs_;
};
}
std::shared_ptr<const ResultActionFactory> make_native_prepared_result_action(e::PlanningOwnerAccess &access,
        NativeAdaptiveSparkPlanExec::NativePtr controller, NativeReadPreparedServices::Ptr services,
        NativeReadSession::Ptr session, e::SparkPlan::Ptr native_plan, const NativeRDDExecution &execution, PlanningRequestContext request) {
    require_prepared(controller && services && session && execution.query.native_job &&
        execution.result_plan.matches(access, native_plan, execution.query),
        "prepared Result factory requires its exact lowered candidate");
    // Validate the lowering view without replacing the source candidate:
    // the original QueryStages own completion events and Shuffle IDs.
    controller->validate_result_candidate(native_plan);
    auto inputs = std::make_shared<PreparedResultInputs>(access,controller,services,session,execution.query.native_job,std::move(request));
    return std::make_shared<PreparedResultFactory>(std::move(inputs));
}
} // namespace lemo
