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
#include "cspark/catalyst/plans/query_plan.hpp"
#include "cspark/catalyst/plans/physical/partitioning.hpp"
#include "cspark/catalyst/util/lazy_try.hpp"
#include "cspark/rdd/rdd.hpp"
#include <any>
#include <mutex>

namespace duckdb { class DataChunk; }
namespace cspark::broadcast { template<class T> class Broadcast; }
namespace cspark::connector { class WriterCommitMessage; }
namespace cspark::catalyst { class LogicalPlan; }
namespace cspark::execution {
class ExecSubqueryExpression;
class SparkPlanRDDBackend;
class WriteFilesSpec;
// These are the upstream RDD/Broadcast/commit-message roles, not aliases to
// an old PhysicalRDDGraph and not a new row codec. Concrete native RDD/backend,
// writes and broadcast payload implementations remain separate dependencies.
class SparkPlan : public catalyst::QueryPlan<SparkPlan> {
public:
    using BatchRDD = rdd::RDD<duckdb::DataChunk>;
    using BatchRDDPtr = std::shared_ptr<BatchRDD>;
    using WriteRDDPtr = std::shared_ptr<rdd::RDD<connector::WriterCommitMessage>>;
    inline static const catalyst::TreeNodeTag<std::shared_ptr<const catalyst::LogicalPlan>> LOGICAL_PLAN_TAG{"logical_plan"};
    inline static const catalyst::TreeNodeTag<std::shared_ptr<const catalyst::LogicalPlan>> LOGICAL_PLAN_INHERITED_TAG{"logical_plan_inherited"};
    virtual int32_t id() const { return id_; }
    virtual bool supports_columnar() const { return false; }
    virtual bool supports_row_based() const { return !supports_columnar(); }
    virtual std::optional<std::vector<std::string>> vector_types() const { return {}; }
    std::shared_ptr<const catalyst::LogicalPlan> logical_link() const;
    void set_logical_link(std::shared_ptr<const catalyst::LogicalPlan>) const;
    virtual catalyst::PartitioningPtr output_partitioning() const;
    virtual std::vector<std::shared_ptr<const catalyst::Distribution>> required_child_distribution() const;
    virtual std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const;
    // Bind one backend atomically across this final physical tree. Does not
    // change prepare/wait/canonicalized execution or install a planner.
    void bind_rdd_backend(std::shared_ptr<const SparkPlanRDDBackend>) const;
    virtual BatchRDDPtr execute() const final;
    virtual BatchRDDPtr execute_columnar() const final;
    // Native type-erasure bridge for generic broadcast delegation by reuse.
    // The same source prepare/wait/canonicalization/cache path owns both APIs.
    virtual std::any execute_broadcast_value() const final;
    template<class T> std::shared_ptr<broadcast::Broadcast<T>> execute_broadcast() const {
        return std::any_cast<std::shared_ptr<broadcast::Broadcast<T>>>(execute_broadcast_value());
    }
    virtual WriteRDDPtr execute_write(const WriteFilesSpec &) const;
    virtual void prepare() const final;
    virtual void cleanup_resources() const;
protected:
    SparkPlan();
    template<class Function> decltype(auto) execute_query(Function &&query) const {
        // RDDOperationScope/session propagation is not yet wired; preserve
        // the source prepare -> wait -> query ordering independently of it.
        prepare();
        wait_for_subqueries();
        return std::forward<Function>(query)();
    }
    std::shared_ptr<const SparkPlanRDDBackend> rdd_backend() const;
    virtual void prepare_subqueries() const;
    virtual void wait_for_subqueries() const;
    virtual void do_prepare() const {}
    virtual BatchRDDPtr do_execute() const = 0;
    virtual BatchRDDPtr do_execute_columnar() const;
    virtual std::any do_execute_broadcast() const;
    virtual WriteRDDPtr do_execute_write(const WriteFilesSpec &) const;
    static std::string format_field(const std::string &, const Attributes &);
private:
    void set_logical_link(std::shared_ptr<const catalyst::LogicalPlan>, bool inherited) const;
    void reject_canonicalized_execution() const;
    const int32_t id_;
    mutable std::recursive_mutex preparation_mutex_;
    mutable bool prepared_ = false;
    mutable std::mutex rdd_backend_mutex_;
    mutable bool execution_started_ = false;
    mutable std::shared_ptr<const SparkPlanRDDBackend> rdd_backend_;
    mutable std::vector<std::shared_ptr<const ExecSubqueryExpression>> running_subqueries_;
    const catalyst::LazyTry<BatchRDDPtr> execute_rdd_;
    const catalyst::LazyTry<BatchRDDPtr> execute_columnar_rdd_;
    const catalyst::LazyTry<std::any> execute_broadcast_;
};
class LeafExecNode : public catalyst::LeafLike<SparkPlan> {
public:
    catalyst::AttributeSet produced_attributes() const override { return output_set(); }
    std::string verbose_string_with_operator_id(size_t max_fields = 25) const override;
protected:
    LeafExecNode() : LeafLike(Children{}) {}
};
class UnaryExecNode : public catalyst::UnaryLike<SparkPlan> {
public:
    static std::optional<std::pair<Ptr, Ptr>> unapply(const catalyst::AnyTreeNode::AnyPtr &);
    std::string verbose_string_with_operator_id(size_t max_fields = 25) const override;
protected:
    explicit UnaryExecNode(Ptr child) : UnaryLike(Children{std::move(child)}) {}
};
class BinaryExecNode : public catalyst::BinaryLike<SparkPlan> {
public:
    std::string verbose_string_with_operator_id(size_t max_fields = 25) const override;
protected:
    BinaryExecNode(Ptr left, Ptr right) : BinaryLike(Children{std::move(left), std::move(right)}) {}
};
// basicPhysicalOperators.scala: shared subquery output/property delegation.
// Concrete SubqueryExec futures and native scalar results are not implemented.
class BaseSubqueryExec : public SparkPlan {
public:
    virtual const std::string &name() const = 0;
    virtual const Ptr &child() const = 0;
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
};
} // namespace cspark::execution
