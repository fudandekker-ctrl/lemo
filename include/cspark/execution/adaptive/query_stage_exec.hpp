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
#include "cspark/execution/spark_plan.hpp"
#include "cspark/catalyst/plans/logical/statistics.hpp"
#include "cspark/execution/exchange/shuffle_exchange_exec.hpp"
#include "cspark/rdd/map_output_statistics.hpp"
#include <future>
namespace cspark::execution::adaptive {
namespace detail {
template<class T> class AtomicStageReference final {
public:
    AtomicStageReference() : value_(std::make_shared<const T>()) {}
    std::shared_ptr<const T> get() const { return std::atomic_load(&value_); }
    void set(T value) { std::atomic_store(&value_, std::make_shared<const T>(std::move(value))); }
private:
    mutable std::shared_ptr<const T> value_;
};
}
using StageResultReference = detail::AtomicStageReference<std::optional<std::any>>;
using StageErrorReference = detail::AtomicStageReference<std::optional<std::exception_ptr>>;
// Original runtime publication cells. Construction is private and precedes GC
// allocation; sharing this value is exactly source newReuseInstance sharing.
// Runtime producers remain restricted to native MapStats/results and original
// Task/runtime errors. They do not contain planning handles or own the stage.
class NativeQueryStageCells final {
public:
    static NativeQueryStageCells create() {
        return NativeQueryStageCells(std::make_shared<StageResultReference>(), std::make_shared<StageErrorReference>());
    }
    const std::shared_ptr<StageResultReference> &result() const { return result_; }
    const std::shared_ptr<StageErrorReference> &error() const { return error_; }
private:
    NativeQueryStageCells(std::shared_ptr<StageResultReference> result, std::shared_ptr<StageErrorReference> error) noexcept
        : result_(std::move(result)), error_(std::move(error)) {}
    std::shared_ptr<StageResultReference> result_;
    std::shared_ptr<StageErrorReference> error_;
};
class QueryStageExec : public LeafExecNode {
public:
    using MaterializationFuture = std::shared_future<std::any>;
    using ResultReference = StageResultReference;
    using ErrorReference = StageErrorReference;
    int32_t id() const final { return fields_.get<0>(); }
    Ptr plan() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    const std::string &name() const { return fields_.get<2>(); }
    virtual MaterializationFuture materialize() const final;
    virtual catalyst::Statistics get_runtime_statistics() const = 0;
    std::optional<catalyst::Statistics> compute_stats() const;
    bool is_materialized() const { return result_option()->get()->has_value(); }
    const std::shared_ptr<ErrorReference> &error() const { return cells().error(); }
    bool has_failed() const { return error()->get()->has_value(); }
    Attributes output() const override { return plan()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return plan()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return plan()->output_ordering(); }
    bool supports_row_based() const override { return plan()->supports_row_based(); }
    bool supports_columnar() const override { return plan()->supports_columnar(); }
    void cleanup_resources() const override;
    std::string arg_string(size_t) const override { return std::to_string(id()); }
    std::string code_arguments() const override { return std::to_string(id()) + ", " + plan()->as_code(); }
    JsonFields json_fields() const override { return {{"id", std::to_string(id())}, {"plan", plan()->to_json()}}; }
    std::string simple_string_with_node_id() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    using StageFields = std::tuple<int32_t, cppgc::Member<const SparkPlan>, std::string,
        catalyst::QualifiedNative<NativeQueryStageCells>>;
    struct GCBase { LeafExecNode::GCBase base; StageFields fields; };
    static GCBase prepare_stage(PlanningOwnerAccess &, int32_t, Ptr, std::string, NativeQueryStageCells);
    QueryStageExec(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : LeafExecNode(access, std::move(base.base)), fields_(std::move(base.fields)) {}
    virtual MaterializationFuture do_materialize() const = 0;
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override { return plan()->execute(); }
    PlanningRDD::Ptr do_execute_columnar() const override { return plan()->execute_columnar(); }
    std::any do_execute_broadcast() const override { return plan()->execute_broadcast_value(); }
    const NativeQueryStageCells &cells() const { return fields_.get<3>().get(); }
    const std::shared_ptr<ResultReference> &result_option() const { return cells().result(); }
private:
    friend class AdaptiveSparkPlanExec;
    friend class ShuffleQueryStageCompletion;
    catalyst::PlanningFields<int32_t, cppgc::Member<const SparkPlan>, std::string,
        catalyst::QualifiedNative<NativeQueryStageCells>> fields_;
};
class ExchangeQueryStageExec : public QueryStageExec {
public:
    virtual void cancel(const std::string &reason) const final { do_cancel(reason); }
    virtual PlanningBorrow<const ExchangeQueryStageExec> new_reuse_instance(int32_t, Attributes) const = 0;
    void Trace(cppgc::Visitor *visitor) const override { QueryStageExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    struct GCBase { QueryStageExec::GCBase base; std::tuple<cppgc::Member<const SparkPlan>> fields; };
    static GCBase prepare_exchange(PlanningOwnerAccess &, int32_t, Ptr, Ptr, std::string, NativeQueryStageCells);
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
    using MapStatsPtr = std::shared_ptr<const ::cspark::MapOutputStatistics>;
    virtual ~ShuffleExchangeRuntime() = default;
    virtual QueryStageExec::MaterializationFuture submit_shuffle_job(const ShufflePtr &) = 0;
    virtual void cancel_shuffle_job(const ShufflePtr &, const std::string &) = 0;
    virtual catalyst::Statistics runtime_statistics(const ShufflePtr &) const = 0;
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
        catalyst::QualifiedNative<NativeShuffleRuntime>> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<ShuffleQueryStageExec>;
    static Prepared prepare(PlanningOwnerAccess &, int32_t, Ptr, Ptr, NativeShuffleRuntime,
        NativeQueryStageCells = NativeQueryStageCells::create());
public:
    using MapStatsPtr = ShuffleExchangeRuntime::MapStatsPtr;
    ShuffleQueryStageExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    ShuffleExchangeRuntime::ShufflePtr shuffle() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::shared_ptr<ShuffleExchangeRuntime> &runtime() const { return fields_.get<1>().get().get(); }
    std::optional<int64_t> advisory_partition_size() const { return shuffle()->advisory_partition_size(); }
    MapStatsPtr map_stats() const;
    catalyst::Statistics get_runtime_statistics() const override;
    PlanningBorrow<const ExchangeQueryStageExec> new_reuse_instance(int32_t, Attributes) const override;
    std::string node_name() const override { return "ShuffleQueryStage"; }
    void Trace(cppgc::Visitor *visitor) const override { ExchangeQueryStageExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    MaterializationFuture do_materialize() const override;
    void do_cancel(const std::string &) const override;
    Ptr copy_with_children(Children) const override;
private:
    friend class ShuffleQueryStageCompletion;
    const NativeShuffleRuntime &native_runtime() const { return fields_.get<1>().get(); }
    catalyst::PlanningFields<cppgc::Member<const exchange::ShuffleExchangeLike>,
        catalyst::QualifiedNative<NativeShuffleRuntime>> fields_;
};
class ShuffleQueryStageCompletion final {
public:
    static void success(const ShuffleQueryStageExec &, ShuffleQueryStageExec::MapStatsPtr);
    static void failure(const ShuffleQueryStageExec &, std::exception_ptr);
};
} // namespace cspark::execution::adaptive
namespace cspark::catalyst {
template<> struct NativeQualification<execution::adaptive::NativeQueryStageCells> {
    static void validate(const execution::adaptive::NativeQueryStageCells &value) {
        if (!value.result() || !value.error()) throw std::invalid_argument("invalid native QueryStage cells");
    }
};
template<> struct NativeQualification<execution::adaptive::NativeShuffleRuntime> {
    // Only an already qualified concrete provider can construct this witness.
    static void validate(const execution::adaptive::NativeShuffleRuntime &value) {
        if (!value.get()) throw std::invalid_argument("invalid native Shuffle runtime witness");
    }
};
}
