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
#include "cspark/execution/stream_source_aware_spark_plan.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include <optional>
namespace cspark::execution {
class LocalTableScanExec final : public LeafExecNode, public StreamSourceAwareSparkPlan {
public:
    LocalTableScanExec(Attributes output, std::shared_ptr<const catalyst::LocalRelationData> rows = {},
                       std::shared_ptr<catalyst::SparkDataStream> stream = {},
                       std::optional<int32_t> leaf_node_default_parallelism = {});
    const std::optional<int32_t> &leaf_node_default_parallelism() const { return leaf_node_default_parallelism_; }
    Attributes output() const override { return output_; }
    const std::shared_ptr<const catalyst::LocalRelationData> &rows() const { return rows_; }
    std::shared_ptr<catalyst::SparkDataStream> get_stream() const override { return stream_; }
    uint64_t row_count() const { return rows_ ? rows_->row_count() : 0; }
    std::string node_name() const override { return "LocalTableScan"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"rowCount", std::to_string(row_count())}}; }
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    Ptr do_canonicalize() const override;
    BatchRDDPtr do_execute() const override;
private:
    const std::optional<int32_t> leaf_node_default_parallelism_;
    const Attributes output_;
    const std::shared_ptr<const catalyst::LocalRelationData> rows_;
    const std::shared_ptr<catalyst::SparkDataStream> stream_;
};
} // namespace cspark::execution
