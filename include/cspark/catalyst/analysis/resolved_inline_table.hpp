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
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
namespace cspark::catalyst {
class ResolvedInlineTable final : public LeafNode {
private:
    using StoredRows = std::vector<std::vector<cppgc::Member<const Expression>>>;
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<StoredRows, StoredOutput> fields;
    };
    friend struct NodeFactory<ResolvedInlineTable>;
public:
    using Rows = std::vector<Expression::Children>;
private:
    static GCArgs prepare(PlanningOwnerAccess &, Rows, Attributes);
public:
    ResolvedInlineTable(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Rows rows() const;
    Attributes output() const override;
    void Trace(cppgc::Visitor *visitor) const { LeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "ResolvedInlineTable"; }
    std::string arg_string(size_t) const override { return "rows=" + std::to_string(fields_.get<0>().size()); }
    std::string code_arguments() const override { return arg_string(0); }
    JsonFields json_fields() const override { return {{"rowCount", std::to_string(fields_.get<0>().size())}}; }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::INLINE_TABLE_EVAL}; }
private:
    PlanningFields<StoredRows, StoredOutput> fields_;
};
} // namespace cspark::catalyst
