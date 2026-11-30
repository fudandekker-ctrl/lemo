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
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/catalog/column_array.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
namespace lemo::execution::datasources::v2 {
class V2CreateTableAsSelectBaseExec : public LeafV2CommandExec {
public:
    Attributes output() const override { return {}; }
protected:
    using LeafV2CommandExec::LeafV2CommandExec;
    virtual catalyst::ColumnArray::Ptr get_v2_columns(const catalyst::PlanSchema &, bool force_nullable) const;
    virtual CollectedPlanResult::Ptr write_to_table(PlanningBorrow<const catalyst::TableCatalog>, PlanningBorrow<const catalyst::Table>,
        const catalyst::TableSpec::Properties &, std::shared_ptr<const catalyst::Identifier>, catalyst::LogicalPlan::Ptr, bool overwrite) const;
};
} // namespace lemo::execution::datasources::v2
