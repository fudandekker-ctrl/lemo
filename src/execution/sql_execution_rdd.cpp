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
// C++ adaptation of fixed Spark 4.0.1 SQLExecutionRDD.scala.
#include "cspark/execution/sql_execution_rdd.hpp"
#include "cspark/execution/sql_execution.hpp"
#include "cspark/execution/spark_plan.hpp"
#include <stdexcept>

namespace cspark::catalyst {
template<> struct NativeQualification<execution::SQLRDDCoreAttachment> {
    static execution::SQLRDDCoreAttachment prepare(execution::SQLRDDCoreAttachment value) { return value; }
    static void validate(const execution::SQLRDDCoreAttachment &value) { value.validate(); }
};
}
namespace cspark::execution {
using sql::internal::SQLConf;
SQLExecutionRDD::SQLExecutionRDD(std::shared_ptr<BatchRDD> parent, const SQLConf &conf)
    : BatchRDD(parent), sql_rdd(std::move(parent)), sql_configs_(conf.get_all_confs()),
      local_properties_(util::clone_properties(context()->get_local_properties())), partitioner_(first_parent<duckdb::DataChunk>()->partitioner()) {}
SQLConf::Ptr SQLExecutionRDD::executor_conf() const {
    // Spark ordinary lazy val: retry failed initialization, publish only success.
    std::call_once(conf_once_, [this] {
        auto result = std::make_shared<SQLConf>();
        for (const auto &entry : sql_configs_) result->set_conf_string(entry.first, entry.second);
        executor_conf_ = std::move(result);
    });
    return executor_conf_;
}
SQLConf::ExistingScope SQLExecutionRDD::captured_execution_conf_scope() const {
    return SQLConf::ExistingScope(executor_conf());
}
SQLExecutionRDD::Partitions SQLExecutionRDD::get_partitions() const {
    return *first_parent<duckdb::DataChunk>()->partitions();
}
SQLExecutionRDD::IteratorPtr SQLExecutionRDD::compute(const rdd::Partition &split, TaskContext &context) const {
    if (!context.get_local_property(SQLExecution::EXECUTION_ID_KEY)) {
        return SQLConf::with_existing_conf(executor_conf(), [&] {
            return first_parent<duckdb::DataChunk>()->iterator(split, context);
        });
    }
    return first_parent<duckdb::DataChunk>()->iterator(split, context);
}

void SQLRDDCoreAttachment::validate() const {
    if (!value_ || !parent_ || value_->sql_rdd != parent_ || value_->dependencies()->size() != 1 ||
            value_->first_parent<duckdb::DataChunk>() != parent_)
        throw std::logic_error("SQL planning wrapper differs from its actual native one-to-one dependency");
}
SQLPlanningRDD::Prepared SQLPlanningRDD::prepare(PlanningOwnerAccess &access, PlanningRDD::Ptr parent,
        const SQLConf &conf) {
    if (!parent) throw std::invalid_argument("SQL planning RDD requires its actual prepared parent");
    Inputs inputs{access.member(parent)};
    auto actual_parent = parent->core();
    if (!actual_parent) throw std::invalid_argument("SQL planning RDD parent has no native core");
    auto core = std::make_shared<SQLExecutionRDD>(actual_parent, conf);
    auto attachment = catalyst::qualify_native(SQLRDDCoreAttachment(std::move(core), std::move(actual_parent)));
    return {GCArgs{std::move(inputs), std::move(attachment)}};
}
SQLPlanningRDD::SQLPlanningRDD(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : PlanningRDD(access), fields_(std::move(args)) {}
PlanningRDD::Ptr SQLPlanningRDD::sql_rdd() const {
    return CurrentAccess::get().local(fields_.get<0>().front());
}
PlanningBorrow<const SparkPlan> SQLPlanningRDD::region() const { return sql_rdd()->region(); }
std::shared_ptr<SQLExecutionRDD> SQLPlanningRDD::sql_core() const {
    const auto &attachment = fields_.get<1>().get();
    attachment.validate();
    if (attachment.value()->sql_rdd != sql_rdd()->core())
        throw std::logic_error("SQL planning view lost its actual native input identity");
    return attachment.value();
}
PlanningRDD::BatchRDDPtr SQLPlanningRDD::core() const { return sql_core(); }
catalyst::PlanningChildrenView<const PlanningRDD> SQLPlanningRDD::inputs() const {
    return member_view(fields_.get<0>());
}
void SQLPlanningRDD::Trace(cppgc::Visitor *visitor) const {
    fields_.Trace(visitor);
    PlanningRDD::Trace(visitor);
}
void SQLPlanningRDD::seal_for_execution() const {
    // Reuse the original parent's native core. The wrapper never compiles a
    // plan itself and cannot make Task execution call back into the owner.
    auto scope = sql_core()->captured_execution_conf_scope();
    seal_native_rdd_compute(sql_rdd());
    (void)sql_core();
}
void seal_native_rdd_compute(PlanningRDD::Ptr view) {
    if (!view) throw std::invalid_argument("cannot seal an empty planning RDD view");
    (void)CurrentAccess::get();
    view->seal_for_execution();
}
std::shared_ptr<SQLExecutionRDD> export_execution_rdd(PlanningRDD::Ptr view) {
    auto access = CurrentAccess::get();
    auto sql = access.cast<const SQLPlanningRDD>(view);
    if (!sql) throw std::invalid_argument("native RDD export requires the actual SQL planning wrapper");
    seal_native_rdd_compute(view);
    return sql->sql_core();
}
} // namespace cspark::execution
