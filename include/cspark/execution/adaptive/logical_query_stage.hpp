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
#include "cspark/catalyst/plans/logical/logical_query_stage.hpp"
#include "cspark/execution/spark_plan.hpp"
namespace cspark::execution::adaptive {
// LogicalQueryStage.scala:38-85. Physical plan is an opaque retained field,
// not a Catalyst child or an alternative logical plan family.
class LogicalQueryStage final : public catalyst::LogicalQueryStage {
public:
    LogicalQueryStage(catalyst::LogicalPlan::Ptr, SparkPlan::Ptr, catalyst::StatisticsOptions = {});
    const Ptr &logical_plan() const override { return logical_; }
    std::shared_ptr<const catalyst::QueryPlanNode> physical_plan() const override { return physical_; }
    const SparkPlan::Ptr &physical_spark_plan() const { return physical_; }
    Attributes output() const override { return logical_->output(); }
    bool is_streaming() const override { return streaming_; }
    catalyst::SortOrder::Ordering output_ordering() const override { return ordering_; }
    catalyst::Statistics compute_stats(const catalyst::StatisticsOptions &) const override;
    std::optional<int64_t> max_rows() const override;
    bool is_materialized() const override;
    bool is_direct_stage() const override;
    std::string node_name() const override { return "LogicalQueryStage"; }
    std::string arg_string(size_t fields) const override { return logical_->simple_string(fields); }
    std::string code_arguments() const override { return logical_->as_code() + ", " + physical_->as_code(); }
    JsonFields json_fields() const override { return {{"logicalPlan", logical_->to_json()}, {"physicalPlan", physical_->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const catalyst::LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<catalyst::TreePattern> node_patterns() const override;
private:
    const catalyst::LogicalPlan::Ptr logical_;
    const SparkPlan::Ptr physical_;
    const bool streaming_;
    const catalyst::SortOrder::Ordering ordering_;
    const catalyst::StatisticsOptions options_;
};
} // namespace cspark::execution::adaptive
