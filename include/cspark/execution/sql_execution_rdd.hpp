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
// C++ adaptation of Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// sql/core/.../execution/SQLExecutionRDD.scala (full class).
#pragma once
#include "cspark/rdd/rdd.hpp"
#include "cspark/sql/internal/sql_conf.hpp"
#include "cspark/execution/planning_rdd.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
namespace duckdb { class DataChunk; }
namespace duckdb { class DataChunk; }
namespace cspark::execution {
class SQLExecutionRDD : public rdd::RDD<duckdb::DataChunk> {
public:
    using BatchRDD = rdd::RDD<duckdb::DataChunk>;
    SQLExecutionRDD(std::shared_ptr<BatchRDD>, const sql::internal::SQLConf &);
    // Source var retained independently of the original one-to-one dependency.
    std::shared_ptr<BatchRDD> sql_rdd;
    std::shared_ptr<const rdd::Partitioner> partitioner() const override { return partitioner_; }
    IteratorPtr compute(const rdd::Partition &, TaskContext &) const override;
    // Synchronous native EP compilation must use this same captured config,
    // rather than the caller's ambient SQLConf or another configuration copy.
    sql::internal::SQLConf::ExistingScope captured_execution_conf_scope() const;
    // Native Job attachment provenance. These are the actual constructing
    // Context's property values, independent of later caller-thread mutation.
    const std::shared_ptr<const LocalProperties> &captured_local_properties() const { return local_properties_; }
    std::string formatted_class_name() const override { return "SQLExecutionRDD"; }
protected:
    Partitions get_partitions() const override;
private:
    sql::internal::SQLConf::Ptr executor_conf() const;
    const sql::internal::SQLConf::Entries sql_configs_;
    const std::shared_ptr<const LocalProperties> local_properties_;
    const std::shared_ptr<const rdd::Partitioner> partitioner_;
    mutable std::once_flag conf_once_;
    mutable sql::internal::SQLConf::Ptr executor_conf_;
};

// Closed native attachment created only while preparing SQLPlanningRDD. It
// records the real wrapper and its real parent, never a planning view or root.
class SQLRDDCoreAttachment final {
public:
    const std::shared_ptr<SQLExecutionRDD> &value() const noexcept { return value_; }
    void validate() const;
private:
    friend class SQLPlanningRDD;
    SQLRDDCoreAttachment(std::shared_ptr<SQLExecutionRDD> value, std::shared_ptr<SQLExecutionRDD::BatchRDD> parent) noexcept
        : value_(std::move(value)), parent_(std::move(parent)) {}
    const std::shared_ptr<SQLExecutionRDD> value_;
    const std::shared_ptr<SQLExecutionRDD::BatchRDD> parent_;
};

// The planning cache owns this managed attachment. The original SQLExecutionRDD
// remains a native RDD, retains its one-to-one dependency and captured config,
// and never points back to this view.
class SQLPlanningRDD final : public PlanningRDD {
    friend struct catalyst::NodeFactory<SQLPlanningRDD>;
    using Inputs = std::vector<cppgc::Member<const PlanningRDD>>;
    using Core = catalyst::QualifiedNative<SQLRDDCoreAttachment>;
    using GCArgs = std::tuple<Inputs, Core>;
    struct Prepared { GCArgs args; };
    static Prepared prepare(PlanningOwnerAccess &, PlanningRDD::Ptr, const sql::internal::SQLConf &);
public:
    SQLPlanningRDD(PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningBorrow<const SparkPlan> region() const override;
    BatchRDDPtr core() const override;
    catalyst::PlanningChildrenView<const PlanningRDD> inputs() const override;
    PlanningRDD::Ptr sql_rdd() const;
    std::shared_ptr<SQLExecutionRDD> sql_core() const;
    void Trace(cppgc::Visitor *) const override;
private:
    void seal_for_execution() const override;
    const catalyst::PlanningFields<Inputs, Core> fields_;
};
} // namespace cspark::execution
