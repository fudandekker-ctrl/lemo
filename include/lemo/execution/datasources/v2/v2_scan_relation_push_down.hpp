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
#include "lemo/catalyst/plans/logical/data_source_v2_scan_relation.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/planning/operation_patterns.hpp"
#include "lemo/execution/datasources/v2/scan_builder_holder.hpp"
#include "lemo/execution/datasources/v2/push_down_utils.hpp"
#include "lemo/execution/datasources/v2/scan_aggregate_pushdown_resolution.hpp"
namespace lemo::execution::datasources::v2 {
// Fixed seven-pass rule. Builder state never escapes apply(); optional native
// function translation/refusal is separate from the relational rewrite driver.
class V2ScanRelationPushDown final : public catalyst::Rule<catalyst::LogicalPlan>, public catalyst::PredicateHelper {
    struct GCArgs {
        cppgc::Member<const catalyst::PhysicalOperation> physical;
        cppgc::Member<const catalyst::ScanOperation> scan;
        cppgc::Member<const catalyst::CollapseProject> collapse;
        cppgc::Member<const ScanAggregatePushdownResolution> aggregates;
        cppgc::Member<const LegacyFilterTranslation> legacy;
    };
    friend struct catalyst::NodeFactory<V2ScanRelationPushDown>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::CollapseProjectOptions = {},
        ScanAggregatePushdownResolution::Ptr = {}, LegacyFilterTranslation::Ptr = {});
public:
    V2ScanRelationPushDown(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "org.apache.spark.sql.execution.datasources.v2.V2ScanRelationPushDown"),
          physical_(args.physical), scan_(args.scan), collapse_(args.collapse),
          aggregates_(args.aggregates), legacy_(args.legacy) {}
    Ptr apply(const Ptr &) const override;
    Ptr push_down_aggregates(const Ptr &) const;
    Ptr build_scan_with_pushed_aggregate(const Ptr &) const;
    Ptr prune_columns(const Ptr &) const;
    Ptr push_down_sample(const Ptr &) const;
    Ptr push_down_limit_and_offset(const Ptr &) const;
    void Trace(cppgc::Visitor *) const override;
private:
    Ptr create_scan_builder(const Ptr &) const;
    Ptr push_down_filters(const Ptr &) const;
    Ptr rewrite_aggregate(PlanningBorrow<const catalyst::Aggregate>) const;
    std::pair<Ptr, bool> push_down_limit(const Ptr &, int32_t) const;
    bool push_down_offset(const Ptr &, int32_t) const;
    catalyst::Expression::Ptr add_cast_if_needed(catalyst::Expression::Ptr, const catalyst::AnnotatedType &) const;
    catalyst::Scan::Ptr get_wrapped_scan(catalyst::Scan::Ptr, ScanBuilderHolder::HolderPtr) const;
    cppgc::Member<const catalyst::PhysicalOperation> physical_;
    cppgc::Member<const catalyst::ScanOperation> scan_;
    cppgc::Member<const catalyst::CollapseProject> collapse_;
    cppgc::Member<const ScanAggregatePushdownResolution> aggregates_;
    cppgc::Member<const LegacyFilterTranslation> legacy_;
};
} // namespace lemo::execution::datasources::v2
