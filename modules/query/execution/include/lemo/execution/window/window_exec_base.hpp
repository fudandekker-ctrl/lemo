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
#include "lemo/execution/spark_plan.hpp"
namespace lemo::execution::window {
// WindowExecBase.scala. Only permanent planning properties are implemented;
// frame evaluation, native memory management and spill remain Task-local work.
class WindowExecBase : public UnaryExecNode {
public:
    using NamedList = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
    virtual NamedList window_expressions() const = 0;
    virtual Expressions partition_spec() const = 0;
    virtual bool require_all_cluster_keys_for_distribution() const { return false; }
    virtual catalyst::SortOrder::Ordering order_spec() const = 0;
    Attributes output() const override {
        auto result = child()->output();
        for (const auto &window : window_expressions()) result.push_back(window->to_attribute());
        return result;
    }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override {
        auto access = catalyst::CurrentAccess::get();
        if (partition_spec().empty()) return {catalyst::NodeFactory<catalyst::AllTuples>::make(access)};
        return {catalyst::NodeFactory<catalyst::ClusteredDistribution>::make(access, partition_spec(), require_all_cluster_keys_for_distribution())};
    }
    std::vector<catalyst::SortOrder::Ordering> required_child_ordering() const override {
        auto access = catalyst::CurrentAccess::get();
        catalyst::SortOrder::Ordering result;
        for (const auto &partition : partition_spec())
            result.push_back(catalyst::NodeFactory<catalyst::SortOrder>::make(access, partition, catalyst::SortDirection::ascending()));
        const auto ordering = order_spec();
        result.insert(result.end(), ordering.begin(), ordering.end());
        return {result};
    }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
protected:
    WindowExecBase(PlanningOwnerAccess &access, GCBase &&base) noexcept : UnaryExecNode(access, std::move(base)) {}
};
} // namespace lemo::execution::window
