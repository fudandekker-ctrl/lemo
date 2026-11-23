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
#include "cspark/catalyst/analysis/multi_instance_relation.hpp"
namespace cspark::catalyst {
class Range final : public LeafNode, public MultiInstanceRelation {
public:
    static Attributes get_output_attrs();
    Range(int64_t start, int64_t end, int64_t step = 1, std::optional<int32_t> num_slices = {},
          Attributes output = get_output_attrs(), bool is_streaming = false);
    int64_t start() const { return start_; }
    int64_t end() const { return end_; }
    int64_t step() const { return step_; }
    std::optional<int32_t> num_slices() const { return slices_; }
    const BigInt &num_elements() const { return count_; }
    Attributes output() const override { return output_; }
    bool is_streaming() const override { return streaming_; }
    SortOrder::Ordering output_ordering() const override;
    Ptr new_instance() const override;
    std::optional<int64_t> max_rows() const override;
    std::optional<int64_t> max_rows_per_partition() const override;
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "Range"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const int64_t start_, end_, step_;
    const std::optional<int32_t> slices_;
    const Attributes output_;
    const bool streaming_;
    const BigInt count_;
};
} // namespace cspark::catalyst
