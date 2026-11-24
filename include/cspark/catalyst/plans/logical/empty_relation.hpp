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
private:
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const LogicalPlan>, bool, std::vector<cppgc::Member<const SortOrder>>> fields;
    };
    friend struct NodeFactory<EmptyRelation>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr);
public:
    EmptyRelation(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Ptr logical() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return logical()->output(); }
    bool is_streaming() const override { return fields_.get<1>(); }
    SortOrder::Ordering output_ordering() const override { auto access = CurrentAccess::get(); return FieldRead<std::vector<cppgc::Member<const SortOrder>>>::read(access, fields_.get<2>()); }
    Statistics compute_stats(const StatisticsOptions &) const override { return Statistics(0, BigInt(0)); }
    std::optional<int64_t> max_rows() const override { return 0; }
    std::optional<int64_t> max_rows_per_partition() const override { return 0; }
    std::string node_name() const override { return "EmptyRelation"; }
    std::string arg_string(size_t fields) const override { return logical()->simple_string(fields); }
    std::string code_arguments() const override { return logical()->as_code(); }
    JsonFields json_fields() const override { return {{"logical", logical()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &other) const override { return logical()->fast_equals(*static_cast<const EmptyRelation &>(other).logical()); }
    size_t parameter_hash() const override { return logical()->hash_code(); }
private:
    PlanningFields<cppgc::Member<const LogicalPlan>, bool, std::vector<cppgc::Member<const SortOrder>>> fields_;
};
} // namespace cspark::catalyst
