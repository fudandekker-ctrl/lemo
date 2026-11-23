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
class AdaptiveSparkPlanExec;
namespace detail {
// C++17 counterpart of the source AtomicReference used for planner completion
// facts. Reuse shares this cell; a result's payload is an owned opaque handle.
template<class T> class AtomicStageReference {
public:
    AtomicStageReference() : value_(std::make_shared<const T>()) {}
    std::shared_ptr<const T> get() const { return std::atomic_load(&value_); }
    void set(T value) { std::atomic_store(&value_, std::make_shared<const T>(std::move(value))); }
private:
    mutable std::shared_ptr<const T> value_;
};
}
// QueryStageExec.scala:47-157. Leaf in ordinary physical traversal; plan is a
// retained non-child. These facts are AQE completion notifications, never a
// second Task/Attempt/generation/output-selection state machine.
class QueryStageExec : public LeafExecNode {
public:
    using MaterializationFuture = std::shared_future<std::any>;
    using ResultReference = detail::AtomicStageReference<std::optional<std::any>>;
    using ErrorReference = detail::AtomicStageReference<std::optional<std::exception_ptr>>;
    int32_t id() const final { return stage_id_; }
    const Ptr &plan() const { return plan_; }
    const std::string &name() const { return name_; }
    virtual MaterializationFuture materialize() const final;
    virtual catalyst::Statistics get_runtime_statistics() const = 0;
    std::optional<catalyst::Statistics> compute_stats() const;
    bool is_materialized() const { return result_option_->get()->has_value(); }
    const std::shared_ptr<ErrorReference> &error() const { return error_; }
    bool has_failed() const { return error_->get()->has_value(); }
    Attributes output() const override { return plan_->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return plan_->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return plan_->output_ordering(); }
    bool supports_row_based() const override { return plan_->supports_row_based(); }
    bool supports_columnar() const override { return plan_->supports_columnar(); }
    void cleanup_resources() const override;
    std::string arg_string(size_t) const override { return std::to_string(stage_id_); }
    std::string code_arguments() const override { return std::to_string(stage_id_) + ", " + plan_->as_code(); }
    JsonFields json_fields() const override { return {{"id", std::to_string(stage_id_)}, {"plan", plan_->to_json()}}; }
    std::string simple_string_with_node_id() const override;
protected:
    QueryStageExec(int32_t stage_id, Ptr plan, std::string class_name);
    virtual MaterializationFuture do_materialize() const = 0;
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    BatchRDDPtr do_execute() const override { return plan_->execute(); }
    BatchRDDPtr do_execute_columnar() const override { return plan_->execute_columnar(); }
    std::any do_execute_broadcast() const override { return plan_->execute_broadcast_value(); }
    std::shared_ptr<ResultReference> result_option_ = std::make_shared<ResultReference>();
    std::shared_ptr<ErrorReference> error_ = std::make_shared<ErrorReference>();
private:
    friend class AdaptiveSparkPlanExec;
    const std::shared_ptr<ResultReference> &result_option() const { return result_option_; }
    const int32_t stage_id_;
    const Ptr plan_;
    const std::string name_;
};
// QueryStageExec.scala:166-185. Concrete Shuffle/Broadcast classes must retain
// original Exchange submit/cancel/reuse behavior; none is fabricated here.
class ExchangeQueryStageExec : public QueryStageExec {
public:
    virtual void cancel(const std::string &reason) const final { do_cancel(reason); }
    virtual std::shared_ptr<const ExchangeQueryStageExec> new_reuse_instance(int32_t, Attributes) const = 0;
protected:
    ExchangeQueryStageExec(int32_t id, Ptr plan, Ptr canonicalized, std::string class_name);
    virtual void do_cancel(const std::string &) const = 0;
    Ptr do_canonicalize() const override { return canonicalized_; }
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    const Ptr &canonicalized_plan() const { return canonicalized_; }
private:
    const Ptr canonicalized_;
};

// Per-execution bridge to the original Shuffle job/output owner. Submission
// must be idempotent and nonblocking: repeated calls for the same actual
// Exchange return the same future, including from a serialized completion turn.
// The fixed future payload is MapStatsPtr, including a typed null shared_ptr.
// This role does not select Attempts, choose generations or install plans.
class ShuffleExchangeRuntime {
public:
    using ShufflePtr = std::shared_ptr<const exchange::ShuffleExchangeLike>;
    using MapStatsPtr = std::shared_ptr<const ::cspark::MapOutputStatistics>;
    virtual ~ShuffleExchangeRuntime() = default;
    virtual QueryStageExec::MaterializationFuture submit_shuffle_job(const ShufflePtr &) = 0;
    virtual void cancel_shuffle_job(const ShufflePtr &, const std::string &) = 0;
    virtual catalyst::Statistics runtime_statistics(const ShufflePtr &) const = 0;
};
class ShuffleQueryStageCompletion;
// QueryStageExec.scala:195-235. Runtime is execution-local, not mutable state
// bound to the replayable physical Exchange or the compiled artifact.
class ShuffleQueryStageExec final : public ExchangeQueryStageExec {
public:
    using MapStatsPtr = ShuffleExchangeRuntime::MapStatsPtr;
    ShuffleQueryStageExec(int32_t id, Ptr plan, Ptr canonicalized,
        std::shared_ptr<ShuffleExchangeRuntime> runtime);
    const ShuffleExchangeRuntime::ShufflePtr &shuffle() const { return shuffle_; }
    const std::shared_ptr<ShuffleExchangeRuntime> &runtime() const { return runtime_; }
    std::optional<int64_t> advisory_partition_size() const { return shuffle_->advisory_partition_size(); }
    MapStatsPtr map_stats() const;
    catalyst::Statistics get_runtime_statistics() const override;
    std::shared_ptr<const ExchangeQueryStageExec> new_reuse_instance(int32_t, Attributes) const override;
    std::string node_name() const override { return "ShuffleQueryStage"; }
protected:
    MaterializationFuture do_materialize() const override;
    void do_cancel(const std::string &) const override;
    Ptr copy_with_children(Children) const override;
private:
    friend class ShuffleQueryStageCompletion;
    const ShuffleExchangeRuntime::ShufflePtr shuffle_;
    const std::shared_ptr<ShuffleExchangeRuntime> runtime_;
};
// Only the serialized event owner invokes these typed notifications. Success
// rechecks the already-armed job's exact future payload; future readiness alone
// never publishes a stage fact or authorizes an output generation.
class ShuffleQueryStageCompletion final {
public:
    static void success(const ShuffleQueryStageExec &, ShuffleQueryStageExec::MapStatsPtr);
    static void failure(const ShuffleQueryStageExec &, std::exception_ptr);
};
} // namespace cspark::execution::adaptive
