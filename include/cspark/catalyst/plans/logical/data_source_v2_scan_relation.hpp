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
public:
    DataSourceV2ScanRelation(std::shared_ptr<const DataSourceV2Relation>, Scan::Ptr,
        Attributes, std::optional<Expressions> key_grouped_partitioning = {},
        std::optional<SortOrder::Ordering> ordering = {});
    const std::shared_ptr<const DataSourceV2Relation> &relation() const { return relation_; }
    const Scan::Ptr &scan() const { return scan_; }
    Attributes output() const override { return output_; }
    const std::optional<Expressions> &key_grouped_partitioning() const { return key_grouped_partitioning_; }
    const std::optional<SortOrder::Ordering> &ordering() const { return ordering_; }
    std::string name() const override { return relation_->name(); }
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "DataSourceV2ScanRelation"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const std::shared_ptr<const DataSourceV2Relation> relation_;
    const Scan::Ptr scan_;
    const Attributes output_;
    const std::optional<Expressions> key_grouped_partitioning_;
    const std::optional<SortOrder::Ordering> ordering_;
};
} // namespace cspark::catalyst
