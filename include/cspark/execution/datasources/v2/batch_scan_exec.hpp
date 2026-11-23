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
#include "cspark/execution/spark_plan.hpp"
#include "cspark/catalyst/catalog/table.hpp"
#include "cspark/catalyst/connector/read/scan.hpp"
namespace cspark::execution::datasources::v2 {
// BatchScanExec.scala ordinary batch fields. Storage partition joins, reported
// ordering and runtime filtering require their original mechanisms before use.
// The query owns Scan; the separate ordinary lazy values retry failed initializers.
class BatchScanExec final : public LeafExecNode {
public:
    BatchScanExec(Attributes output, catalyst::Scan::Ptr scan, Expressions runtime_filters,
        std::optional<catalyst::SortOrder::Ordering> ordering,
        std::shared_ptr<const catalyst::Table> table,
        std::optional<Expressions> key_grouped_partitioning = {});
    Attributes output() const override { return output_; }
    const catalyst::Scan::Ptr &scan() const { return scan_; }
    const Expressions &runtime_filters() const { return runtime_filters_; }
    const std::optional<catalyst::SortOrder::Ordering> &ordering() const { return ordering_; }
    const std::shared_ptr<const catalyst::Table> &table() const { return table_; }
    const std::optional<Expressions> &key_grouped_partitioning() const { return key_grouped_partitioning_; }
    const catalyst::Batch::Ptr &batch() const;
    const catalyst::Batch::Partitions &input_partitions() const;
    // Ordinary ungrouped partitions: one input split per logical scan partition.
    std::vector<catalyst::Batch::Partitions> partitions() const;
    catalyst::SortOrder::Ordering output_ordering() const override { return ordering_.value_or(catalyst::SortOrder::Ordering{}); }
    std::string node_name() const override { return "BatchScan " + table_->name(); }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    Ptr do_canonicalize() const override;
    BatchRDDPtr do_execute() const override;
    BatchRDDPtr do_execute_columnar() const override;
private:
    const Attributes output_;
    const catalyst::Scan::Ptr scan_;
    const Expressions runtime_filters_;
    const std::optional<catalyst::SortOrder::Ordering> ordering_;
    const std::shared_ptr<const catalyst::Table> table_;
    const std::optional<Expressions> key_grouped_partitioning_;
    mutable std::once_flag batch_once_, partitions_once_;
    mutable catalyst::Batch::Ptr batch_;
    mutable catalyst::Batch::Partitions input_partitions_;
};
} // namespace cspark::execution::datasources::v2
