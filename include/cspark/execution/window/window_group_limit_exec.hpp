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
namespace cspark::execution::window {
enum class WindowGroupLimitMode { Partial, Final };
class WindowGroupLimitExec final : public UnaryExecNode {
public:
    WindowGroupLimitExec(Expressions partitions, catalyst::SortOrder::Ordering orders,
        catalyst::Expression::Ptr rank_like_function, int32_t limit, WindowGroupLimitMode mode, Ptr child);
    const Expressions &partition_spec() const { return partitions_; }
    const catalyst::SortOrder::Ordering &order_spec() const { return orders_; }
    const catalyst::Expression::Ptr &rank_like_function() const { return rank_like_function_; }
    int32_t limit() const { return limit_; }
    WindowGroupLimitMode mode() const { return mode_; }
    Attributes output() const override { return child()->output(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    std::vector<std::shared_ptr<const catalyst::Distribution>> required_child_distribution() const override;
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override;
    std::string node_name() const override { return "WindowGroupLimit"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25) + "," + child()->as_code(); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    BatchRDDPtr do_execute() const override;
private:
    const Expressions partitions_;
    const catalyst::SortOrder::Ordering orders_;
    const catalyst::Expression::Ptr rank_like_function_;
    const int32_t limit_;
    const WindowGroupLimitMode mode_;
};
} // namespace cspark::execution::window
