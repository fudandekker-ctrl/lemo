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
#include "cspark/catalyst/plans/logical/range.hpp"
namespace cspark::execution {
struct RangePartitionBounds {
    int64_t start, end, step;
};
class RangeExec final : public LeafExecNode {
public:
    using LogicalRangePtr = PlanningBorrow<const catalyst::Range>;
private:
    using Stored = std::tuple<cppgc::Member<const catalyst::Range>, std::optional<int32_t>, int32_t>;
    struct GCArgs { GCBase base; Stored fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<RangeExec>;
    static Prepared prepare(PlanningOwnerAccess &, LogicalRangePtr, std::optional<int32_t> = {});
public:
    RangeExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { LeafExecNode::Trace(visitor); fields_.Trace(visitor); }
    LogicalRangePtr range() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    int64_t start() const { return range()->start(); }
    int64_t end() const { return range()->end(); }
    int64_t step() const { return range()->step(); }
    int32_t num_slices() const { return fields_.get<2>(); }
    const catalyst::BigInt &num_elements() const { return range()->num_elements(); }
    bool is_empty_range() const { return start() == end() || ((start() < end()) != (step() > 0)); }
    Attributes output() const override { return range()->output(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return range()->output_ordering(); }
    catalyst::PartitioningPtr output_partitioning() const override;
    RangePartitionBounds partition_bounds(int32_t partition) const;
    std::string node_name() const override { return "Range"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return range()->as_code(); }
    JsonFields json_fields() const override { return {{"range", range()->to_json()}, {"numSlices", std::to_string(num_slices())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &other) const override { return range()->fast_equals(*static_cast<const RangeExec &>(other).range()); }
    size_t parameter_hash() const override { return range()->hash_code(); }
    Ptr do_canonicalize() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    std::optional<int32_t> default_parallelism() const { return fields_.get<1>(); }
    catalyst::PlanningFields<cppgc::Member<const catalyst::Range>, std::optional<int32_t>, int32_t> fields_;
};
} // namespace cspark::execution
