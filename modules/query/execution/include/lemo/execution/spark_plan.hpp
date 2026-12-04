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
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/catalyst/plans/physical/partitioning.hpp"
#include "lemo/execution/native_broadcast_payload.hpp"
#include "lemo/catalyst/analysis/planning_stage_state.hpp"
#include "lemo/execution/planning_rdd.hpp"
#include "lemo/execution/collected_subquery_result.hpp"
#include "lemo/rdd/rdd.hpp"
#include "lemo/execution/metric/sql_metrics.hpp"
#include <any>
#include <mutex>

namespace duckdb { class DataChunk; }
namespace lemo { class NativeSourceReplanCompilation; }
namespace lemo::broadcast { template<class T> class Broadcast; }
namespace lemo::connector { class WriterCommitMessage; }
namespace lemo::catalyst { class LogicalPlan; }
namespace lemo::execution {
namespace adaptive { class AdaptiveSparkPlanExec; }
class ExecSubqueryExpression;
class SparkPlanRDDBackend;
class WriteFilesSpec;
class QueryExecutionSession;
class InputAdapter;
// These are the upstream RDD/Broadcast/commit-message roles, not aliases to
// an old PhysicalRDDGraph and not a new row codec. Concrete native RDD/backend,
// writes and broadcast payload implementations remain separate dependencies.
class SparkPlan : public catalyst::QueryPlan<SparkPlan> {
public:
    using BatchRDD = rdd::RDD<duckdb::DataChunk>;
    using BatchRDDPtr = std::shared_ptr<BatchRDD>;
    using WriteRDDPtr = std::shared_ptr<rdd::RDD<connector::WriterCommitMessage>>;
    inline static const catalyst::TreeNodeTag<PlanningBorrow<const catalyst::LogicalPlan>> LOGICAL_PLAN_TAG{"logical_plan"};
    inline static const catalyst::TreeNodeTag<PlanningBorrow<const catalyst::LogicalPlan>> LOGICAL_PLAN_INHERITED_TAG{"logical_plan_inherited"};
    virtual int32_t id() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *) const override;
    virtual bool supports_columnar() const { return false; }
    virtual bool supports_row_based() const { return !supports_columnar(); }
    virtual std::optional<std::vector<std::string>> vector_types() const { return {}; }
    PlanningBorrow<const catalyst::LogicalPlan> logical_link() const;
    void set_logical_link(PlanningBorrow<const catalyst::LogicalPlan>) const;
    virtual catalyst::PartitioningPtr output_partitioning() const;
    virtual std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const;
    virtual std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const;
    // Bind one backend atomically across this final physical tree. Does not
    // change prepare/wait/canonicalized execution or install a planner.
    void bind_rdd_backend(PlanningBorrow<const SparkPlanRDDBackend>) const;
    virtual PlanningRDD::Ptr execute() const final;
    virtual PlanningRDD::Ptr execute_columnar() const final;
    // Native type-erasure bridge for generic broadcast delegation by reuse.
    // The same source prepare/wait/canonicalization/cache path owns both APIs.
    virtual std::any execute_broadcast_value() const final;
    NativeBroadcastPayload execute_broadcast_payload() const;
    template<class T> std::shared_ptr<broadcast::Broadcast<T>> execute_broadcast() const {
        return std::any_cast<std::shared_ptr<broadcast::Broadcast<T>>>(execute_broadcast_value());
    }
    virtual WriteRDDPtr execute_write(const WriteFilesSpec &) const;
    virtual CollectedPlanResult::Ptr execute_collect() const;
    virtual CollectedPlanResult::Ptr execute_take(int32_t) const;
    virtual CollectedPlanResult::Ptr execute_tail(int32_t) const;
    virtual CollectedPlanResult::IteratorPtr execute_to_iterator() const;
    virtual std::pair<uint64_t, CollectedPlanResult::IteratorPtr> execute_collect_iterator() const;
    virtual void prepare() const final;
    virtual void cleanup_resources() const;
    virtual metric::SQLMetricMap metrics() const { return {}; }
    virtual void reset_metrics() const;
    metric::SQLMetric::Ptr long_metric(const std::string &name) const { return metrics().at(name); }
protected:
    SparkPlan(PlanningOwnerAccess &, PreparedOrigin &&) noexcept;
    // Existing nodes that capture the source construction Session expose it
    // here. This hook does not add a second Session field or activation stack.
    virtual PlanningBorrow<const QueryExecutionSession> copy_context_session() const { return {}; }
    Ptr with_make_copy_context(const std::function<Ptr()> &) const override;
    template<class Function> decltype(auto) execute_query(Function &&query) const {
        // RDDOperationScope/session propagation is not yet wired; preserve
        // the source prepare -> wait -> query ordering independently of it.
        prepare();
        wait_for_subqueries();
        return std::forward<Function>(query)();
    }
    friend class ::lemo::NativeSourceReplanCompilation;
    // Source InputAdapter is in the sql package and delegates the child's
    // protected[sql] doExecuteBroadcast directly, bypassing its public cache.
    friend class InputAdapter;
    PlanningBorrow<const SparkPlanRDDBackend> rdd_backend() const;
    virtual void prepare_subqueries() const;
    virtual void wait_for_subqueries() const;
    virtual void do_prepare() const {}
    virtual PlanningRDD::Ptr do_execute() const = 0;
    virtual PlanningRDD::Ptr do_execute_columnar() const;
    virtual std::any do_execute_broadcast() const;
    virtual WriteRDDPtr do_execute_write(const WriteFilesSpec &) const;
    static std::string format_field(const std::string &, const Attributes &);
private:
    friend class adaptive::AdaptiveSparkPlanExec;
    // Lexical, same-owner permission for the exact LogicalQueryStage objects
    // in one optimized AQE input. No global bypass and no graph stored native.
    class AdaptiveLogicalLinkScope final {
    public:
        explicit AdaptiveLogicalLinkScope(PlanningBorrow<const catalyst::LogicalPlan>,
            PlanningBorrow<const catalyst::LogicalPlan> installed = {});
        ~AdaptiveLogicalLinkScope() noexcept;
        AdaptiveLogicalLinkScope(const AdaptiveLogicalLinkScope &) = delete;
        AdaptiveLogicalLinkScope &operator=(const AdaptiveLogicalLinkScope &) = delete;
        bool admits(PlanningBorrow<const catalyst::LogicalPlan>) const;
    private:
        PlanningFrameStamp frame_;
        std::vector<PlanningBorrow<const catalyst::LogicalPlan>> stages_;
        AdaptiveLogicalLinkScope *previous_ = nullptr;
    };
    static thread_local AdaptiveLogicalLinkScope *adaptive_logical_link_scope_;
    void set_logical_link(PlanningBorrow<const catalyst::LogicalPlan>, bool inherited) const;
    void reject_canonicalized_execution() const;
    mutable std::recursive_mutex preparation_mutex_;
    mutable std::mutex rdd_backend_mutex_;
    using StoredFields = std::tuple<int32_t, bool, bool,
        cppgc::Member<const SparkPlanRDDBackend>, std::vector<cppgc::Member<const ExecSubqueryExpression>>>;
    mutable catalyst::PlanningFields<int32_t, bool, bool, cppgc::Member<const SparkPlanRDDBackend>,
        std::vector<cppgc::Member<const ExecSubqueryExpression>>> fields_;
    mutable catalyst::PlanningStageState<PlanningRDD> execute_rdd_, execute_columnar_rdd_;
    mutable PlanningBroadcastStage execute_broadcast_;

};
class LeafExecNode : public catalyst::LeafLike<SparkPlan> {
public:
    catalyst::AttributeSet produced_attributes() const override { return output_set(); }
    std::string verbose_string_with_operator_id(int32_t max_fields = 25) const override;
protected:
    using GCBase = std::tuple<PreparedOrigin, PreparedChildren>;
    static GCBase prepare_base(PlanningOwnerAccess &access) {
        return {capture_origin(), prepare_children(access, {})};
    }
    LeafExecNode(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : LeafLike(access, std::move(std::get<0>(base)), std::move(std::get<1>(base))) {}
    LeafExecNode(PlanningOwnerAccess &access, PreparedOrigin &&origin, PreparedChildren &&children) noexcept
        : LeafLike(access, std::move(origin), std::move(children)) {}
};
class UnaryExecNode : public catalyst::UnaryLike<SparkPlan> {
public:
    static std::optional<std::pair<Ptr, Ptr>> unapply(const catalyst::AnyTreeNode::AnyPtr &);
    std::string verbose_string_with_operator_id(int32_t max_fields = 25) const override;
protected:
    using GCBase = std::tuple<PreparedOrigin, PreparedChildren>;
    static GCBase prepare_base(PlanningOwnerAccess &access, Ptr child) {
        return {capture_origin(), prepare_children(access, {std::move(child)})};
    }
    UnaryExecNode(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : UnaryLike(access, std::move(std::get<0>(base)), std::move(std::get<1>(base))) {}
    UnaryExecNode(PlanningOwnerAccess &access, PreparedOrigin &&origin, PreparedChildren &&children) noexcept
        : UnaryLike(access, std::move(origin), std::move(children)) {}
};
class BinaryExecNode : public catalyst::BinaryLike<SparkPlan> {
public:
    std::string verbose_string_with_operator_id(int32_t max_fields = 25) const override;
protected:
    using GCBase = std::tuple<PreparedOrigin, PreparedChildren>;
    static GCBase prepare_base(PlanningOwnerAccess &access, Ptr left, Ptr right) {
        return {capture_origin(), prepare_children(access, {std::move(left), std::move(right)})};
    }
    BinaryExecNode(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : BinaryLike(access, std::move(std::get<0>(base)), std::move(std::get<1>(base))) {}
    BinaryExecNode(PlanningOwnerAccess &access, PreparedOrigin &&origin, PreparedChildren &&children) noexcept
        : BinaryLike(access, std::move(origin), std::move(children)) {}
};
// basicPhysicalOperators.scala: shared subquery output/property delegation.
// Concrete collection nodes adapt submission/completed results through the native backend.
class BaseSubqueryExec : public SparkPlan {
public:
    using SparkPlan::generate_tree_string;
    // basicPhysicalOperators.scala:784-812: formatted explain emits subqueries
    // separately. Ordinary rendering retains this node but clears both decorations.
    void generate_tree_string(int32_t depth, LastChildren last, TreeStringAppend append,
            bool verbose, std::string, bool, int32_t max_fields,
            bool print_node_id, int32_t indent = 0) const override {
        if (!print_node_id) {
            SparkPlan::generate_tree_string(depth, std::move(last), std::move(append),
                verbose, "", false, max_fields, print_node_id, indent);
        }
    }
    // Owner-local acquisition of an actual completed collection. Providers
    // must never wait for external execution on this owner. No provider is
    // not an empty result, and this API does not submit a job or select output.
    CollectedSubqueryResult::Ptr execute_collect() const override {
        throw std::logic_error("subquery completed native collection provider unavailable");
    }
    virtual const std::string &name() const = 0;
    virtual Ptr child() const = 0;
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
protected:
    BaseSubqueryExec(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
        : SparkPlan(access, std::move(origin)) {}
};
} // namespace lemo::execution
