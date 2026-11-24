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
} // namespace cspark::execution
