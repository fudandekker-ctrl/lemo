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
#include "lemo/catalyst/connector/read/supports_runtime_v2_filtering.hpp"
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/catalog/table.hpp"
#include "lemo/catalyst/connector/read/scan.hpp"
namespace lemo::execution::datasources::v2 {
// The query owns Scan. The original batch identifies the scan independently
// of the runtime-filtered input partition snapshot.
class BatchScanExec final : public LeafExecNode {
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using StoredExpressions = std::vector<cppgc::Member<const catalyst::Expression>>;
    using StoredOrdering = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using Stored = std::tuple<StoredAttributes, cppgc::Member<const catalyst::Scan>, StoredExpressions,
        std::optional<StoredOrdering>, cppgc::Member<const catalyst::Table>, std::optional<StoredExpressions>,
        cppgc::Member<const catalyst::Batch>, bool, std::vector<cppgc::Member<const catalyst::InputPartition>>, bool, bool>;
    struct GCArgs { GCBase base; Stored fields; };
    friend struct catalyst::NodeFactory<BatchScanExec>;
    static GCArgs prepare(PlanningOwnerAccess &, Attributes, catalyst::Scan::Ptr, Expressions,
        std::optional<catalyst::SortOrder::Ordering>, PlanningBorrow<const catalyst::Table>, std::optional<Expressions> = {});
public:
    BatchScanExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Attributes output() const override { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredAttributes>::read(access, std::get<0>(fields_.get<0>())); }
    catalyst::Scan::Ptr scan() const { return catalyst::CurrentAccess::get().local(std::get<1>(fields_.get<0>())); }
    Expressions runtime_filters() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredExpressions>::read(access, std::get<2>(fields_.get<0>())); }
    std::optional<catalyst::SortOrder::Ordering> ordering() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<std::optional<StoredOrdering>>::read(access, std::get<3>(fields_.get<0>())); }
    PlanningBorrow<const catalyst::Table> table() const { return catalyst::CurrentAccess::get().local(std::get<4>(fields_.get<0>())); }
    std::optional<Expressions> key_grouped_partitioning() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<std::optional<StoredExpressions>>::read(access, std::get<5>(fields_.get<0>())); }
    catalyst::Batch::Ptr batch() const;
    catalyst::Scan::Ptr selected_scan() const;
    catalyst::Batch::Partitions input_partitions() const;
    std::vector<catalyst::Batch::Partitions> partitions() const;
    catalyst::SortOrder::Ordering output_ordering() const override { return ordering().value_or(catalyst::SortOrder::Ordering{}); }
    std::string node_name() const override { return "BatchScan " + table()->name(); }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *v) const override { LeafExecNode::Trace(v); fields_.Trace(v); v->Trace(filtered_scan_); }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    Ptr do_canonicalize() const override;
    PlanningRDD::Ptr do_execute() const override;
    PlanningRDD::Ptr do_execute_columnar() const override;
private:
    mutable catalyst::PlanningFields<Stored> fields_;
    mutable cppgc::Member<const catalyst::SupportsRuntimeV2Filtering> filtered_scan_;
};
} // namespace lemo::execution::datasources::v2
