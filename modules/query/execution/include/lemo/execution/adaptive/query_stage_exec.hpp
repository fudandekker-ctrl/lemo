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
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/plans/logical/statistics.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/rdd/map_output_statistics.hpp"
#include "lemo/execution/shuffle_partition_spec.hpp"
#include "lemo/execution/adaptive/materialization_future.hpp"
#include "lemo/execution/adaptive/materialization_native.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
namespace lemo::execution::adaptive {
class QueryStageExec : public LeafExecNode {
public:
    using MaterializationFuture = adaptive::MaterializationFuture;
    int32_t id() const final { return fields_.get<0>(); }
    Ptr plan() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    const std::string &name() const { return fields_.get<2>(); }
    virtual MaterializationFuture materialize() const final;
    virtual catalyst::Statistics get_runtime_statistics() const = 0;
    std::optional<catalyst::Statistics> compute_stats() const;
    bool is_materialized() const { return publication()->has_result(); }
    catalyst::PlanningFailure::Ptr error() const { return publication()->failure(); }
    bool has_failed() const { return publication()->has_failed(); }
    // Fixed submission for Exchange stages; handler-based Result stages have no fixed outcome.
    MaterializationOutcome::Ptr outcome() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    Attributes output() const override { return plan()->output(); }
    std::vector<AnyPtr> inner_children() const override { return {plan()}; }
    catalyst::PartitioningPtr output_partitioning() const override { return plan()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return plan()->output_ordering(); }
    bool supports_row_based() const override { return plan()->supports_row_based(); }
    bool supports_columnar() const override { return plan()->supports_columnar(); }
    CollectedPlanResult::Ptr execute_collect() const override { return plan()->execute_collect(); }
    CollectedPlanResult::Ptr execute_take(int32_t limit) const override { return plan()->execute_take(limit); }
    CollectedPlanResult::Ptr execute_tail(int32_t limit) const override { return plan()->execute_tail(limit); }
    CollectedPlanResult::IteratorPtr execute_to_iterator() const override { return plan()->execute_to_iterator(); }
    void cleanup_resources() const override;
    std::string arg_string(int32_t) const override { return std::to_string(id()); }
    std::string code_arguments() const override { return std::to_string(id()) + ", " + plan()->as_code(); }
    JsonFields json_fields() const override { return {{"id", std::to_string(id())}, {"plan", plan()->to_json()}}; }
    std::string simple_string_with_node_id() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    using StageFields = std::tuple<int32_t, cppgc::Member<const SparkPlan>, std::string,
        cppgc::Member<const MaterializationOutcome>, cppgc::Member<const MaterializationPublication>>;
    struct GCBase { LeafExecNode::GCBase base; StageFields fields; };
    static GCBase prepare_stage(PlanningOwnerAccess &, int32_t, Ptr, std::string, MaterializationOutcome::Ptr, MaterializationPublication::Ptr = {});
    static GCBase prepare_handler_stage(PlanningOwnerAccess &, int32_t, Ptr, std::string);
    QueryStageExec(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : LeafExecNode(access, std::move(base.base)), fields_(std::move(base.fields)) {}
    virtual MaterializationFuture do_materialize() const = 0;
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override { return plan()->execute(); }
    PlanningRDD::Ptr do_execute_columnar() const override { return plan()->execute_columnar(); }
    std::any do_execute_broadcast() const override { return plan()->execute_broadcast_payload(); }
    MaterializationPublication::Ptr publication() const { return catalyst::CurrentAccess::get().local(fields_.get<4>()); }
    void publish_result(NativeMaterializationResult value) const { publication()->publish_result(std::move(value)); }
    void publish_error(catalyst::PlanningFailure::Ptr value) const {
        auto access = catalyst::CurrentAccess::get(); publication()->publish_failure(access, value);
    }
private:
    friend class AdaptiveSparkPlanExec;
    friend class ShuffleQueryStageCompletion;
    friend class BroadcastQueryStageCompletion;
    friend class ResultQueryStageSubmission;
    catalyst::PlanningFields<int32_t, cppgc::Member<const SparkPlan>, std::string,
        cppgc::Member<const MaterializationOutcome>, cppgc::Member<const MaterializationPublication>> fields_;
};
// Spark QueryStageExec.scala:281-310. A successful value has Unit semantics;
// cache data and cache statistics remain owned by the actual scan/builder.
struct TableCacheMaterializationComplete final {};
class TableCacheQueryStageExec final : public QueryStageExec {
public:
    using ScanPtr = PlanningBorrow<const columnar::InMemoryTableScanLike>;
    // Synchronous owner-local submission only. The actual host submits all
    // supplied partitions and settles its outcome after their success/failure.
    // It must not execute a job or wait for it on this planning owner.
    using Handler = catalyst::PlanningClosure<MaterializationFuture(ScanPtr, PlanningRDD::Ptr, std::vector<int32_t>)>;
private:
    using StoredHandler = catalyst::FieldCodec<Handler>::Stored;
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const columnar::InMemoryTableScanLike>, StoredHandler> fields; };
    friend struct catalyst::NodeFactory<TableCacheQueryStageExec>;
    static GCArgs prepare(PlanningOwnerAccess &, int32_t, Ptr, Handler = {});
public:
    TableCacheQueryStageExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : QueryStageExec(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    ScanPtr in_memory_table_scan() const;
    catalyst::Statistics get_runtime_statistics() const override;
    std::string node_name() const override { return "TableCacheQueryStage"; }
    // Runtime adapters use this only after actual all-partition completion.
    static NativeMaterializationResult completed_materialization_result();
    void Trace(cppgc::Visitor *visitor) const override {
        QueryStageExec::Trace(visitor); fields_.Trace(visitor); visitor->Trace(future_);
    }
protected:
    MaterializationFuture do_materialize() const override;
    Ptr copy_with_children(Children) const override;
private:
    Handler handler() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredHandler>::read(access, fields_.get<1>());
    }
    catalyst::PlanningFields<cppgc::Member<const columnar::InMemoryTableScanLike>, StoredHandler> fields_;
    // Ordinary Scala lazy Future: keep a returned failed future, but retry a
    // submission which threw before returning. Copies have a fresh lazy slot.
    mutable cppgc::Member<const MaterializationOutcome> future_;
};
class ExchangeQueryStageExec : public QueryStageExec {
public:
    virtual void cancel(const std::string &reason) const final { do_cancel(reason); }
    virtual PlanningBorrow<const ExchangeQueryStageExec> new_reuse_instance(int32_t, Attributes) const = 0;
    void Trace(cppgc::Visitor *visitor) const override { QueryStageExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    struct GCBase { QueryStageExec::GCBase base; std::tuple<cppgc::Member<const SparkPlan>> fields; };
    static GCBase prepare_exchange(PlanningOwnerAccess &, int32_t, Ptr, Ptr, std::string, MaterializationOutcome::Ptr, MaterializationPublication::Ptr = {});
    ExchangeQueryStageExec(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : QueryStageExec(access, std::move(base.base)), fields_(std::move(base.fields)) {}
    virtual void do_cancel(const std::string &) const = 0;
    Ptr do_canonicalize() const override { return canonicalized_plan(); }
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    Ptr canonicalized_plan() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
private:
    catalyst::PlanningFields<cppgc::Member<const SparkPlan>> fields_;
};
// Runtime collaboration is native. Its actual exchange argument is only a
// checked owner-local call input, never a field in a native provider.
class ShuffleExchangeRuntime {
public:
    using ShufflePtr = PlanningBorrow<const exchange::ShuffleExchangeLike>;
    using MapStatsPtr = std::shared_ptr<const ::lemo::MapOutputStatistics>;
    virtual ~ShuffleExchangeRuntime() = default;
    virtual NativeMaterializationSignal signal() const = 0;
    virtual NativeMaterializationSignal submit_shuffle_job(const ShufflePtr &) = 0;
    virtual void cancel_shuffle_job(const ShufflePtr &, const std::string &) = 0;
    virtual catalyst::Statistics runtime_statistics(const ShufflePtr &) const = 0;
    // Source shuffleDependency.rdd/partitioner counts, not reducer-byte-vector
    // length or a planner parallelism guess. Unknown providers fail closed.
    virtual int32_t shuffle_id(const ShufflePtr &) const {
        throw std::logic_error("actual Shuffle ID provider unavailable");
    }
    virtual int32_t num_mappers(const ShufflePtr &) const {
        throw std::logic_error("actual Shuffle numMappers provider unavailable");
    }
    virtual int32_t num_partitions(const ShufflePtr &) const {
        throw std::logic_error("actual Shuffle partitioner count provider unavailable");
    }
    // Source getMapSizesForReduceId: one size per original map slot, -1 when
    // the current selected view is unavailable. No output selection authority.
    virtual std::vector<int64_t> map_sizes_for_reduce_id(const ShufflePtr &, int32_t, int32_t) const {
        throw std::logic_error("actual per-map Shuffle block sizes provider unavailable");
    }
    // Native equivalent of stage.shuffle.getShuffleRDD(specs), owner-local only.
    // It must use the existing selected-output/Shuffle backend. No static read
    // fallback may ignore the arrangement when the backend is not installed.
    virtual PlanningRDD::Ptr get_shuffle_rdd(const ShufflePtr &, const PartitionSpecs &) {
        throw std::logic_error("AQE Shuffle read requires its actual native partition-spec RDD backend");
    }
    // Lineage is an owner-local call argument supplied by the managed Stage,
    // never a field of a qualified native runtime. Existing providers retain
    // their two-argument behavior when no native lineage was supplied.
    virtual PlanningRDD::Ptr get_shuffle_rdd(const ShufflePtr &shuffle, const PartitionSpecs &specs, PlanningRDD::Ptr source) {
        if (source) throw std::logic_error("native Shuffle reader lineage provider unavailable");
        return get_shuffle_rdd(shuffle,specs);
    }
    // The actual managed read is a lexical owner-local argument. Providers
    // must not retain/recover it through a qualified native runtime.
    virtual PlanningRDD::Ptr get_shuffle_rdd(const ShufflePtr &shuffle, const PartitionSpecs &specs,
            PlanningRDD::Ptr source, SparkPlan::Ptr physical);
};
class NativeShuffleRuntime final {
public:
    template<class T> static NativeShuffleRuntime make(catalyst::QualifiedNative<std::shared_ptr<T>> value) {
        static_assert(std::is_base_of_v<ShuffleExchangeRuntime, T>, "native Shuffle provider role mismatch");
        if (!value.get()) throw std::invalid_argument("ShuffleQueryStage requires its execution-local runtime");
        return NativeShuffleRuntime(value.get());
    }
    const std::shared_ptr<ShuffleExchangeRuntime> &get() const { return value_; }
private:
    explicit NativeShuffleRuntime(std::shared_ptr<ShuffleExchangeRuntime> value) noexcept : value_(std::move(value)) {}
    std::shared_ptr<ShuffleExchangeRuntime> value_;
};
class ShuffleQueryStageCompletion;
class ShuffleQueryStageExec final : public ExchangeQueryStageExec {
    struct GCArgs { GCBase base; std::tuple<cppgc::Member<const exchange::ShuffleExchangeLike>,
        catalyst::QualifiedNative<NativeShuffleRuntime>, cppgc::Member<const PlanningRDD>> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<ShuffleQueryStageExec>;
    static Prepared prepare(PlanningOwnerAccess &, int32_t, Ptr, Ptr, NativeShuffleRuntime,
        MaterializationOutcome::Ptr, MaterializationPublication::Ptr = {}, PlanningRDD::Ptr = {});
public:
    using MapStatsPtr = ShuffleExchangeRuntime::MapStatsPtr;
    ShuffleQueryStageExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    ShuffleExchangeRuntime::ShufflePtr shuffle() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::shared_ptr<ShuffleExchangeRuntime> &runtime() const { return fields_.get<1>().get().get(); }
    PlanningRDD::Ptr read_source() const { return catalyst::CurrentAccess::get().local(fields_.get<2>()); }
    std::optional<int64_t> advisory_partition_size() const { return shuffle()->advisory_partition_size(); }
    MapStatsPtr map_stats() const;
    catalyst::Statistics get_runtime_statistics() const override;
    PlanningBorrow<const ExchangeQueryStageExec> new_reuse_instance(int32_t, Attributes) const override;
    std::string node_name() const override { return "ShuffleQueryStage"; }
    void Trace(cppgc::Visitor *visitor) const override { ExchangeQueryStageExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    PlanningRDD::Ptr do_execute() const override;
    PlanningRDD::Ptr do_execute_columnar() const override;
    MaterializationFuture do_materialize() const override;
    void do_cancel(const std::string &) const override;
    Ptr copy_with_children(Children) const override;
private:
    friend class ShuffleQueryStageCompletion;
    const NativeShuffleRuntime &native_runtime() const { return fields_.get<1>().get(); }
    catalyst::PlanningFields<cppgc::Member<const exchange::ShuffleExchangeLike>,
        catalyst::QualifiedNative<NativeShuffleRuntime>, cppgc::Member<const PlanningRDD>> fields_;
};
class ShuffleQueryStageCompletion final {
public:
    static void success(const ShuffleQueryStageExec &, NativeMaterializationMapStats);
    static void failure(const ShuffleQueryStageExec &, catalyst::PlanningFailure::Ptr);
    static void failure(const ShuffleQueryStageExec &, std::exception_ptr);
};
} // namespace lemo::execution::adaptive
namespace lemo::catalyst {
template<> struct NativeQualification<execution::adaptive::TableCacheMaterializationComplete> {
    static auto prepare(execution::adaptive::TableCacheMaterializationComplete value) { return value; }
    static void validate(const execution::adaptive::TableCacheMaterializationComplete &) noexcept {}
};
template<> struct NativeQualification<execution::adaptive::NativeShuffleRuntime> {
    static execution::adaptive::NativeShuffleRuntime prepare(execution::adaptive::NativeShuffleRuntime value) { return value; }
    // Only an already qualified concrete provider can construct this witness.
    static void validate(const execution::adaptive::NativeShuffleRuntime &value) {
        if (!value.get()) throw std::invalid_argument("invalid native Shuffle runtime witness");
    }
};
}
