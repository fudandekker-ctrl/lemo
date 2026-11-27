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
// Spark 4.0.1 WriteToDataSourceV2Exec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/datasources/v2/v2_create_table_as_select_base_exec.hpp"
namespace lemo::execution::datasources::v2 {
catalyst::ColumnArray::Ptr V2CreateTableAsSelectBaseExec::get_v2_columns(const catalyst::PlanSchema &, bool) const {
    throw std::logic_error("V2CreateTableAsSelectBaseExec.getV2Columns is not implemented (definition-only translation)");
}
CollectedPlanResult::Ptr V2CreateTableAsSelectBaseExec::write_to_table(PlanningBorrow<const catalyst::TableCatalog>, PlanningBorrow<const catalyst::Table>,
        const catalyst::TableSpec::Properties &, std::shared_ptr<const catalyst::Identifier>, catalyst::LogicalPlan::Ptr, bool) const {
    throw std::logic_error("V2CreateTableAsSelectBaseExec.writeToTable is not implemented (definition-only translation)");
}
} // namespace lemo::execution::datasources::v2
