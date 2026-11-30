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
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <atomic>
namespace lemo::catalyst {
class UnionLoop final : public UnionBase {
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnionBase::PreparedChildren children;
        SetOperationOptions options;
        std::tuple<int64_t, std::optional<int32_t>> fields;
    };
    friend struct NodeFactory<UnionLoop>;
    static GCArgs prepare(PlanningOwnerAccess &, int64_t, Ptr, Ptr,
        std::optional<int32_t> = {}, SetOperationOptions = {});
public:
    UnionLoop(PlanningOwnerAccess &, GCArgs &&) noexcept;
    int64_t id() const { return fields_.get<0>(); }
    Ptr anchor() const { return children()[0]; }
    Ptr recursion() const { return children()[1]; }
    std::optional<int32_t> limit() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnionBase::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "UnionLoop"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<int64_t, std::optional<int32_t>> fields_;
};
class UnionLoopRef final : public LeafNode, public MultiInstanceRelation {
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<int64_t, StoredOutput, bool> fields;
    };
    friend struct NodeFactory<UnionLoopRef>;
    static GCArgs prepare(PlanningOwnerAccess &, int64_t, Attributes, bool);
public:
    UnionLoopRef(PlanningOwnerAccess &, GCArgs &&) noexcept;
    int64_t loop_id() const { return fields_.get<0>(); }
    bool accumulated() const { return fields_.get<2>(); }
    Attributes output() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
    Ptr new_instance() const final;
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "UnionLoopRef"; }
    std::string verbose_string_with_operator_id(int32_t max_fields = 25) const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<int64_t, StoredOutput, bool> fields_;
};
class CTERelationDef final : public UnaryNode {
public:
    using OriginalPlanWithPredicates = std::pair<Ptr, Expressions>;
    static int64_t new_id();
private:
    using StoredOriginal = std::pair<cppgc::Member<const LogicalPlan>, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<int64_t, std::optional<StoredOriginal>, bool, bool> fields;
    };
    friend struct NodeFactory<CTERelationDef>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, int64_t = new_id(),
        std::optional<OriginalPlanWithPredicates> = {}, bool = false, bool = false);
public:
    CTERelationDef(PlanningOwnerAccess &, GCArgs &&) noexcept;
    int64_t id() const { return fields_.get<0>(); }
    std::optional<OriginalPlanWithPredicates> original_plan_with_predicates() const;
    bool under_subquery() const { return fields_.get<2>(); }
    // PG MATERIALIZED is a semantic optimization fence, not a reuse hint.
    bool materialized() const { return fields_.get<3>(); }
    Attributes output() const override { return resolved() ? child()->output() : Attributes{}; }
    bool has_self_reference_as_cte_ref() const;
    bool has_self_reference_as_union_loop_ref() const;
    void Trace(cppgc::Visitor *visitor) const override {
        UnaryNode::Trace(visitor); fields_.Trace(visitor); self_reference_cache_.Trace(visitor);
    }
    std::string node_name() const override { return "CTERelationDef"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    // The historical tuple is traced but is not ordinary children/expressions.
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CTE}; }
private:
    PlanningFields<int64_t, std::optional<StoredOriginal>, bool, bool> fields_;
    mutable PlanningFields<std::optional<bool>, std::optional<bool>> self_reference_cache_;
};
class CTERelationRef final : public LeafNode, public MultiInstanceRelation {
private:
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<int64_t, bool, StoredOutput, bool, std::optional<StatisticsStored>, bool> fields;
    };
    friend struct NodeFactory<CTERelationRef>;
    static GCArgs prepare(PlanningOwnerAccess &, int64_t, bool, Attributes, bool,
        std::optional<Statistics> = {}, bool = false);
public:
    CTERelationRef(PlanningOwnerAccess &, GCArgs &&) noexcept;
    int64_t cte_id() const { return fields_.get<0>(); }
    bool recursive() const { return fields_.get<5>(); }
    bool resolved() const override { return fields_.get<1>(); }
    bool is_streaming() const override { return fields_.get<3>(); }
    Attributes output() const override;
    std::optional<Statistics> stats_opt() const;
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
    Ptr new_instance() const final;
    PlanningBorrow<const CTERelationRef> with_new_stats(std::optional<Statistics>) const;
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "CTERelationRef"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto attrs = output(); return {attrs.begin(), attrs.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CTE}; }
private:
    PlanningFields<int64_t, bool, StoredOutput, bool, std::optional<StatisticsStored>, bool> fields_;
};
class WithCTE final : public LogicalPlan {
public:
    using Definitions = std::vector<PlanningBorrow<const CTERelationDef>>;
private:
    using StoredChildren = std::vector<cppgc::Member<const LogicalPlan>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<StoredChildren> fields; };
    friend struct NodeFactory<WithCTE>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Definitions);
public:
    WithCTE(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Ptr plan() const { return children().back(); }
    Definitions cte_defs() const;
    PlanningChildrenView<const LogicalPlan> children() const final { return this->member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { LogicalPlan::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return plan()->output(); }
    std::optional<int64_t> max_rows() const override { return plan()->max_rows(); }
    std::optional<int64_t> max_rows_per_partition() const override { return plan()->max_rows_per_partition(); }
    PlanningBorrow<const WithCTE> with_new_plan(Ptr) const;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_with_cte(*this); }
    std::string node_name() const override { return "WithCTE"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CTE}; }
private:
    PlanningFields<StoredChildren> fields_;
};
class CTEInChildrenMarker {
public:
    virtual ~CTEInChildrenMarker() = default;
    virtual LogicalPlan::Ptr with_cte_defs(const WithCTE::Definitions &) const = 0;
};
template<class PlanBase> class CTEInChildren : public PlanBase, public CTEInChildrenMarker {
public:
    using PlanBase::PlanBase;
    LogicalPlan::Ptr with_cte_defs(const WithCTE::Definitions &definitions) const override {
        auto access = CurrentAccess::get();
        LogicalPlan::Children children;
        for (const auto &child : this->children()) children.push_back(NodeFactory<WithCTE>::make(access, child, definitions));
        return this->with_new_children(std::move(children));
    }
};
class UnresolvedWith final : public UnaryNode {
public:
    using Relations = std::vector<std::pair<std::string, PlanningBorrow<const SubqueryAlias>>>;
private:
    using StoredRelations = std::vector<std::pair<std::string, cppgc::Member<const SubqueryAlias>>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<StoredRelations, bool> fields;
    };
    friend struct NodeFactory<UnresolvedWith>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Relations, bool = false);
public:
    UnresolvedWith(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Relations cte_relations() const;
    bool allow_recursion() const { return fields_.get<1>(); }
    Attributes output() const override { return child()->output(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    std::vector<AnyPtr> inner_children() const override;
    std::string node_name() const override { return "UnresolvedWith"; }
    std::string simple_string(int32_t max_fields = 25) const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_WITH}; }
private:
    PlanningFields<StoredRelations, bool> fields_;
};
} // namespace lemo::catalyst
