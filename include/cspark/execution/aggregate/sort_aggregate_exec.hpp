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
#include "cspark/execution/aggregate/base_aggregate_exec.hpp"
namespace cspark::execution::aggregate {
class SortAggregateExec final : public BaseAggregateExec<PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>> {
public:
    using Base = BaseAggregateExec<PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>>;
    SortAggregateExec(std::optional<Expressions> required_child_distribution_expressions,
        bool is_streaming, std::optional<int32_t> num_shuffle_partitions,
        NamedList grouping_expressions, AggregateList aggregate_expressions,
        Attributes aggregate_attributes, int32_t initial_input_buffer_offset,
        NamedList result_expressions, Ptr child, catalyst::AliasProjectionOptions options = {});
    const std::optional<Expressions> &required_child_distribution_expressions() const override { return required_; }
    bool is_streaming() const override { return streaming_; }
    std::optional<int32_t> num_shuffle_partitions() const override { return partitions_; }
    const NamedList &grouping_expressions() const override { return groups_; }
    const AggregateList &aggregate_expressions() const override { return aggregates_; }
    const Attributes &aggregate_attributes() const override { return attributes_; }
    int32_t initial_input_buffer_offset() const override { return offset_; }
    const NamedList &result_expressions() const override { return results_; }
    std::shared_ptr<const SortAggregateExec> with_aggregate_expressions_and_child(AggregateList, Ptr) const;
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override;
    std::string node_name() const override { return "SortAggregate"; }
    std::string simple_string(size_t max_fields = 25) const override;
    std::string verbose_string(size_t max_fields = 25) const override;
    std::string arg_string(size_t max_fields) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    catalyst::SortOrder::Ordering ordering_expressions() const override;
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    BatchRDDPtr do_execute() const override;
private:
    const std::optional<Expressions> required_;
    const bool streaming_;
    const std::optional<int32_t> partitions_;
    const NamedList groups_;
    const AggregateList aggregates_;
    const Attributes attributes_;
    const int32_t offset_;
    const NamedList results_;
};
} // namespace cspark::execution::aggregate
