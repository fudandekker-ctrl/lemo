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
#include "cspark/execution/joins/hash_join.hpp"
#include "cspark/execution/joins/hashed_relation_broadcast_mode.hpp"
namespace cspark::execution::joins {
struct BroadcastHashJoinOptions { int32_t output_partitioning_expand_limit = 8; };
class BroadcastHashJoinExec final : public HashJoin<> {
public:
    BroadcastHashJoinExec(Expressions left_keys, Expressions right_keys, catalyst::JoinType::Ptr,
        catalyst::BuildSide, std::optional<catalyst::Expression::Ptr> condition, Ptr left, Ptr right,
        bool null_aware_anti_join = false, BroadcastHashJoinOptions = {});
    const Expressions &left_keys() const override { return left_keys_; }
    const Expressions &right_keys() const override { return right_keys_; }
    const catalyst::JoinType::Ptr &join_type() const override { return type_; }
    catalyst::BuildSide build_side() const override { return build_side_; }
    const std::optional<catalyst::Expression::Ptr> &condition() const override { return condition_; }
    bool is_null_aware_anti_join() const { return null_aware_; }
    BroadcastHashJoinOptions options() const { return options_; }
    catalyst::PartitioningPtr output_partitioning() const override;
    std::vector<std::shared_ptr<const catalyst::Distribution>> required_child_distribution() const override;
    std::string node_name() const override { return "BroadcastHashJoin"; }
    std::string arg_string(size_t max_fields = 25) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    BatchRDDPtr do_execute() const override;
private:
    catalyst::PartitioningPtr expand(const catalyst::PartitioningPtr &) const;
    const Expressions left_keys_, right_keys_;
    const catalyst::JoinType::Ptr type_;
    const catalyst::BuildSide build_side_;
    const std::optional<catalyst::Expression::Ptr> condition_;
    const bool null_aware_;
    const BroadcastHashJoinOptions options_;
};
} // namespace cspark::execution::joins
