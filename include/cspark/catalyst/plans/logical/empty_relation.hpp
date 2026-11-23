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
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
class EmptyRelation final : public LeafNode {
public:
    explicit EmptyRelation(Ptr logical);
    const Ptr &logical() const { return logical_; }
    Attributes output() const override { return logical_->output(); }
    bool is_streaming() const override { return streaming_; }
    SortOrder::Ordering output_ordering() const override { return ordering_; }
    Statistics compute_stats(const StatisticsOptions &) const override { return Statistics(0, BigInt(0)); }
    std::optional<int64_t> max_rows() const override { return 0; }
    std::optional<int64_t> max_rows_per_partition() const override { return 0; }
    std::string node_name() const override { return "EmptyRelation"; }
    std::string arg_string(size_t fields) const override { return logical_->simple_string(fields); }
    std::string code_arguments() const override { return logical_->as_code(); }
    JsonFields json_fields() const override { return {{"logical", logical_->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &other) const override { return logical_->fast_equals(*static_cast<const EmptyRelation &>(other).logical_); }
    size_t parameter_hash() const override { return logical_->hash_code(); }
private:
    const Ptr logical_;
    const bool streaming_;
    const SortOrder::Ordering ordering_;
};
} // namespace cspark::catalyst
