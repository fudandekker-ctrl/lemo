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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
// LogicalPlan.scala:236-258. The execution module supplies the concrete
// physical statistics bridge without a Catalyst -> execution dependency.
class LogicalQueryStage : public LeafNode {
public:
    virtual Ptr logical_plan() const = 0;
    virtual PlanningBorrow<const QueryPlanNode> physical_plan() const = 0;
    virtual bool is_materialized() const = 0;
    virtual bool is_direct_stage() const = 0;
protected:
    LogicalQueryStage(PlanningOwnerAccess &access,PreparedOrigin &&origin,LeafLike<LogicalPlan>::PreparedChildren &&children) noexcept
        :LeafNode(access,std::move(origin),std::move(children)) {}
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::LOGICAL_QUERY_STAGE}; }
};
} // namespace cspark::catalyst
