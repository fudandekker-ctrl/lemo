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
#include "cspark/catalyst/plans/logical/data_source_v2_relation.hpp"
#include "cspark/catalyst/connector/read/scan.hpp"
namespace cspark::catalyst {
// Shared LP/physical scan boundary check; metadata-only, never opens input.
void validate_scan_output(const Scan &, const LogicalPlan::Attributes &);
// Fixed DataSourceV2Relation.scala:145-167. This leaf retains its source relation
// as a Product field, not a tree child. Unlike DataSourceV2Relation, the source
// ScanRelation does not implement MultiInstanceRelation/newInstance.
class DataSourceV2ScanRelation final : public LeafNode, public NamedRelation {
private:
    using Relation = PlanningBorrow<const DataSourceV2Relation>;
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    using StoredExpressions = std::optional<std::vector<cppgc::Member<const Expression>>>;
    using StoredOrdering = std::optional<std::vector<cppgc::Member<const SortOrder>>>;
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const DataSourceV2Relation>, cppgc::Member<const Scan>, StoredOutput, StoredExpressions, StoredOrdering> fields;
    };
    friend struct NodeFactory<DataSourceV2ScanRelation>;
    static GCArgs prepare(PlanningOwnerAccess &, Relation, Scan::Ptr, Attributes,
        std::optional<Expressions> = {}, std::optional<SortOrder::Ordering> = {});
public:
    DataSourceV2ScanRelation(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Relation relation() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    Scan::Ptr scan() const { auto access = CurrentAccess::get(); return access.local(fields_.get<1>()); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<2>()); }
    std::optional<Expressions> key_grouped_partitioning() const { auto access = CurrentAccess::get(); return FieldRead<StoredExpressions>::read(access, fields_.get<3>()); }
    std::optional<SortOrder::Ordering> ordering() const { auto access = CurrentAccess::get(); return FieldRead<StoredOrdering>::read(access, fields_.get<4>()); }
    std::string name() const override { return relation()->name(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "DataSourceV2ScanRelation"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const DataSourceV2Relation>, cppgc::Member<const Scan>, StoredOutput, StoredExpressions, StoredOrdering> fields_;
};
} // namespace cspark::catalyst
