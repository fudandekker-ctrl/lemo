/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/adaptive/query_stage_exec.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include <chrono>
#include <limits>
#include <numeric>
namespace lemo::execution::adaptive {
PlanningRDD::Ptr ShuffleExchangeRuntime::get_shuffle_rdd(const ShufflePtr &shuffle,
        const PartitionSpecs &specs, PlanningRDD::Ptr source, SparkPlan::Ptr physical) {
    if (source && specs.empty()) {
        const auto stage = catalyst::CurrentAccess::get().cast<const ShuffleQueryStageExec>(physical);
        if (!stage || stage->shuffle() != shuffle || stage->read_source() != source)
            throw std::invalid_argument("ordinary Shuffle reader requires its original Stage lineage");
        return source;
    }
    return get_shuffle_rdd(shuffle, specs, source);
}
PlanningRDD::Ptr ShuffleQueryStageExec::do_execute() const {
    const auto source = read_source();
    // Empty specs preserve the ordinary reader domain. Native providers may
    // adapt only its positional output view for a ReusedExchange instance.
    return source ? runtime()->get_shuffle_rdd(shuffle(), {}, source, self()) : plan()->execute();
}
PlanningRDD::Ptr ShuffleQueryStageExec::do_execute_columnar() const {
    // Native readers carry batches already. Keep the ordinary reader's
    // Stage-specific view and its cache when a source was registered.
    return read_source() ? execute() : QueryStageExec::do_execute_columnar();
}
QueryStageExec::GCBase QueryStageExec::prepare_stage(PlanningOwnerAccess &access, int32_t id,
        Ptr plan, std::string class_name, MaterializationOutcome::Ptr outcome, MaterializationPublication::Ptr publication) {
    if (!plan) throw std::invalid_argument("QueryStageExec requires its retained physical plan");
    auto stored_plan = access.member(plan);
    auto name = std::move(class_name) + "-" + std::to_string(id);
    if (!outcome) throw std::invalid_argument("QueryStageExec requires its source-issued materialization outcome");
    auto stored_outcome = access.member(outcome);
    if (!publication) publication = MaterializationPublication::create(access);
    auto stored_publication = access.member(publication);
    return {LeafExecNode::prepare_base(access), StageFields{id, stored_plan, std::move(name), stored_outcome, stored_publication}};
}
QueryStageExec::GCBase QueryStageExec::prepare_handler_stage(PlanningOwnerAccess &access,
        int32_t id, Ptr plan, std::string class_name) {
    if (!plan) throw std::invalid_argument("QueryStageExec requires its retained physical plan");
    auto publication = MaterializationPublication::create(access);
    return {LeafExecNode::prepare_base(access), StageFields{id, access.member(plan),
        std::move(class_name) + "-" + std::to_string(id), cppgc::Member<const MaterializationOutcome>{}, access.member(publication)}};
}
QueryStageExec::MaterializationFuture QueryStageExec::materialize() const {
    // No once flag and no result/error publication here. The source concrete
    // Exchange owns job submission; the AQE event owner publishes completion.
    auto future = do_materialize();
    if (!future.valid()) throw std::logic_error("QueryStageExec materialization returned an empty future");
    auto access = catalyst::CurrentAccess::get();
    (void)access.member(future.outcome()); // Handler futures must belong to this owner.
    const auto fixed = outcome();
    if (fixed && future.outcome() != fixed) throw std::logic_error("QueryStageExec materialization returned a foreign outcome");
    return future;
}
std::optional<catalyst::Statistics> QueryStageExec::compute_stats() const {
    if (!is_materialized()) return {};
    auto result = get_runtime_statistics();
    result.size_in_bytes = std::max(result.size_in_bytes, catalyst::BigInt(0));
    if (result.row_count) result.row_count = std::max(*result.row_count, catalyst::BigInt(0));
    result.is_runtime = true;
    return result;
}
void QueryStageExec::cleanup_resources() const {
    plan()->cleanup_resources();
    SparkPlan::cleanup_resources();
}
std::string QueryStageExec::simple_string_with_node_id() const {
    const auto stats = compute_stats();
    return SparkPlan::simple_string_with_node_id() + (stats ? ", " + stats->to_string() : std::string{});
}
SparkPlan::Ptr QueryStageExec::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("QueryStageExec has no ordinary expression fields");
    return copy_with_children({});
}
bool QueryStageExec::same_parameters(const SparkPlan &other) const {
    const auto &stage = static_cast<const QueryStageExec &>(other);
    return id() == stage.id() && plan()->fast_equals(*stage.plan());
}
size_t QueryStageExec::parameter_hash() const { return std::hash<int32_t>{}(id()) * 31U + plan()->hash_code(); }
TableCacheQueryStageExec::GCArgs TableCacheQueryStageExec::prepare(PlanningOwnerAccess &access,
        int32_t id, Ptr plan, Handler handler) {
    const auto scan = access.cast<const columnar::InMemoryTableScanLike>(plan);
    if (!scan) throw std::invalid_argument("wrong plan for table cache stage: expected actual InMemoryTableScanLike");
    return {prepare_handler_stage(access, id, plan, "TableCacheQueryStageExec"),
        {access.member(scan), catalyst::FieldCodec<Handler>::store(access, handler)}};
}
TableCacheQueryStageExec::ScanPtr TableCacheQueryStageExec::in_memory_table_scan() const {
    return catalyst::CurrentAccess::get().local(fields_.get<0>());
}
catalyst::Statistics TableCacheQueryStageExec::get_runtime_statistics() const {
    return in_memory_table_scan()->runtime_statistics();
}
NativeMaterializationResult TableCacheQueryStageExec::completed_materialization_result() {
    return NativeMaterializationResult::from(catalyst::qualify_native(TableCacheMaterializationComplete{}));
}
QueryStageExec::MaterializationFuture TableCacheQueryStageExec::do_materialize() const {
    auto access = catalyst::CurrentAccess::get();
    if (future_) return MaterializationFuture(access.local(future_));
    const auto scan = in_memory_table_scan();
    MaterializationFuture future;
    if (scan->is_materialized()) {
        // Source Future.successful(()), justified only by the actual cache's
        // completed state. AQE publication still happens through its event.
        catalyst::PlanningFailure::Ptr closed;
        try { throw std::logic_error("table cache completed source closed before settlement"); }
        catch (...) { closed = catalyst::PlanningFailure::capture_current(access); }
        const auto outcome = MaterializationOutcome::from_signal(access, NativeMaterializationSignal::create(), closed);
        auto producer = MaterializationProducerGuard::create(access, outcome);
        producer.success(completed_materialization_result());
        future = MaterializationFuture(outcome);
    } else {
        // Source evaluates baseCacheRDD before submitJob. No downstream scan
        // RDD, selected outputs, cached stats or planner guesses can replace it.
        const auto rdd = scan->base_cache_rdd();
        if (!rdd) throw std::logic_error("table cache requires its actual baseCacheRDD");
        const auto core = rdd->core();
        if (!core) throw std::logic_error("table cache baseCacheRDD has no actual native RDD core");
        const auto partitions = core->partitions();
        if (!partitions || partitions->size() > size_t(std::numeric_limits<int32_t>::max()))
            throw std::logic_error("table cache baseCacheRDD partition domain is unavailable or too large");
        std::vector<int32_t> ids(partitions->size());
        std::iota(ids.begin(), ids.end(), int32_t(0));
        const auto submit = handler();
        if (!submit) throw std::logic_error("actual asynchronous all-partition table cache materialization provider unavailable");
        future = submit(scan, rdd, std::move(ids));
        if (!future.valid()) throw std::logic_error("table cache materialization provider returned an empty future");
    }
    // Validate owner identity before publishing the ordinary lazy value.
    future_ = access.member(future.outcome());
    return future;
}
SparkPlan::Ptr TableCacheQueryStageExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("TableCacheQueryStage remains a physical leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<TableCacheQueryStageExec>::make(access, id(), plan(), handler());
}

ExchangeQueryStageExec::GCBase ExchangeQueryStageExec::prepare_exchange(PlanningOwnerAccess &access,
        int32_t id, Ptr plan, Ptr canonicalized, std::string class_name, MaterializationOutcome::Ptr outcome, MaterializationPublication::Ptr publication) {
    if (!canonicalized) throw std::invalid_argument("Exchange query stage requires its pre-optimization canonical plan");
    auto stored = access.member(canonicalized);
    return {prepare_stage(access, id, plan, std::move(class_name), outcome, publication), {stored}};
}
bool ExchangeQueryStageExec::same_parameters(const SparkPlan &other) const {
    return QueryStageExec::same_parameters(other) && canonicalized_plan()->fast_equals(*static_cast<const ExchangeQueryStageExec &>(other).canonicalized_plan());
}
size_t ExchangeQueryStageExec::parameter_hash() const { return QueryStageExec::parameter_hash() * 31U + canonicalized_plan()->hash_code(); }

namespace {
ShuffleExchangeRuntime::ShufflePtr actual_shuffle(const SparkPlan::Ptr &plan) {
    if (const auto shuffle = catalyst::CurrentAccess::get().cast<const exchange::ShuffleExchangeLike>(plan)) return shuffle;
    if (const auto reused = catalyst::CurrentAccess::get().cast<const exchange::ReusedExchangeExec>(plan))
        if (const auto shuffle = catalyst::CurrentAccess::get().cast<const exchange::ShuffleExchangeLike>(reused->child())) return shuffle;
    throw std::invalid_argument("ShuffleQueryStage requires its actual ShuffleExchangeLike or ReusedExchangeExec");
}
void require_shuffle(bool valid, const char *message) {
    if (!valid) throw std::logic_error(message);
}
}
ShuffleQueryStageExec::Prepared ShuffleQueryStageExec::prepare(PlanningOwnerAccess &access, int32_t id,
        Ptr plan, Ptr canonicalized, NativeShuffleRuntime runtime, MaterializationOutcome::Ptr outcome, MaterializationPublication::Ptr publication, PlanningRDD::Ptr read_source) {
    auto shuffle = access.member(actual_shuffle(plan));
    if (!runtime.get() || !outcome || !runtime.get()->signal().same_source(outcome->signal()))
        throw std::invalid_argument("ShuffleQueryStage requires its runtime source outcome");
    auto native_runtime = catalyst::qualify_native(std::move(runtime));
    return {{prepare_exchange(access, id, plan, canonicalized, "ShuffleQueryStageExec", outcome, publication),
        {shuffle, std::move(native_runtime), access.member(read_source)}}};
}
ShuffleQueryStageExec::ShuffleQueryStageExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : ExchangeQueryStageExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
QueryStageExec::MaterializationFuture ShuffleQueryStageExec::do_materialize() const {
    const auto submitted = runtime()->submit_shuffle_job(shuffle());
    if (!submitted.same_source(outcome()->signal()))
        throw std::logic_error("ShuffleQueryStage runtime returned a foreign submission signal");
    return MaterializationFuture(outcome());
}
void ShuffleQueryStageExec::do_cancel(const std::string &reason) const {
    runtime()->cancel_shuffle_job(shuffle(), reason);
}
catalyst::Statistics ShuffleQueryStageExec::get_runtime_statistics() const {
    return runtime()->runtime_statistics(shuffle());
}
ShuffleQueryStageExec::MapStatsPtr ShuffleQueryStageExec::map_stats() const {
    require_shuffle(is_materialized(), "ShuffleQueryStage map statistics require published materialization");
    const auto stats = publication()->result().get_if<NativeMaterializationMapStats>();
    require_shuffle(stats != nullptr, "ShuffleQueryStage materialization has an invalid typed payload");
    return stats->value();
}

PlanningBorrow<const ExchangeQueryStageExec> ShuffleQueryStageExec::new_reuse_instance(int32_t id, Attributes output) const {
    auto access = catalyst::CurrentAccess::get();
    if (!shuffle()->can_supply_output(output))
        throw std::invalid_argument("shuffle stage reuse changed positional output types or nullability");
    auto reused = catalyst::NodeFactory<exchange::ReusedExchangeExec>::make(access, std::move(output), shuffle());
    return catalyst::NodeFactory<ShuffleQueryStageExec>::make(access, id, reused, canonicalized_plan(), native_runtime(), outcome(), publication(), read_source());
}
SparkPlan::Ptr ShuffleQueryStageExec::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("ShuffleQueryStage remains a physical leaf");
    auto access = catalyst::CurrentAccess::get();
    return catalyst::NodeFactory<ShuffleQueryStageExec>::make(access, id(), plan(), canonicalized_plan(), native_runtime(), outcome(), MaterializationPublication::Ptr{}, read_source());
}
void ShuffleQueryStageCompletion::success(const ShuffleQueryStageExec &stage, NativeMaterializationMapStats stats) {
    require_shuffle(!stage.has_failed(), "failed ShuffleQueryStage cannot publish a late success");
    const auto future = stage.materialize();
    require_shuffle(future.ready(), "ShuffleQueryStage cannot publish a pending submission");
    const auto payload = future.get_ready();
    const auto actual = payload.get_if<NativeMaterializationMapStats>();
    require_shuffle(actual && actual->same_source(stats),
        "ShuffleQueryStage success differs from its actual runtime submission");
    if (stage.is_materialized()) {
        const auto old = stage.publication()->result().get_if<NativeMaterializationMapStats>();
        require_shuffle(old && old->same_source(stats), "ShuffleQueryStage success conflicts with published materialization");
        return;
    }
    stage.publication()->publish_result(payload);
}
void ShuffleQueryStageCompletion::failure(const ShuffleQueryStageExec &stage, catalyst::PlanningFailure::Ptr error) {
    require_shuffle(bool(error), "ShuffleQueryStage failure requires its actual exception record");
    require_shuffle(!stage.is_materialized(), "materialized ShuffleQueryStage cannot accept a late failure");
    auto access = catalyst::CurrentAccess::get();
    const auto previous = stage.error();
    if (previous) {
        require_shuffle(previous == error, "ShuffleQueryStage failure conflicts with its published exception");
        return;
    }
    stage.publication()->publish_failure(access, error);
}
void ShuffleQueryStageCompletion::failure(const ShuffleQueryStageExec &stage, std::exception_ptr error) {
    require_shuffle(bool(error), "ShuffleQueryStage failure requires its actual exception");
    require_shuffle(!stage.is_materialized(), "materialized ShuffleQueryStage cannot accept a late failure");
    auto access = catalyst::CurrentAccess::get();
    if (const auto previous = stage.error()) {
        require_shuffle(previous->matches_native_exception(error), "ShuffleQueryStage failure conflicts with its published exception");
        return;
    }
    if (const auto settled = stage.outcome()->failure()) {
        if (settled->matches_native_exception(error)) {
            failure(stage, settled);
            return;
        }
    }
    failure(stage, catalyst::PlanningFailure::capture(access, std::move(error)));
}
} // namespace lemo::execution::adaptive
