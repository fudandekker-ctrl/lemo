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
#include "cspark/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "cspark/catalyst/rules/rule.hpp"
namespace cspark::execution::datasources::v2 {
// Fixed V2ScanRelationPushDown.createScanBuilder and PushDownUtils.pruneColumns
// default branch. Installs a fresh builder per relation occurrence, performs no
// optional pushdown and retains every original relational consumer. This is the
// conservative no-pushdown path, not the full pushdown rule family.
class V2ScanRelationPushDown final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<V2ScanRelationPushDown>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.execution.datasources.v2.V2ScanRelationPushDown"}; }
public:
    V2ScanRelationPushDown(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
};
} // namespace cspark::execution::datasources::v2
