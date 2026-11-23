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
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/analysis/multi_instance_relation.hpp"
#include <atomic>
namespace cspark::catalyst {
class UnionLoop final : public UnionBase {
public:
    UnionLoop(int64_t id, Ptr anchor, Ptr recursion, std::optional<int32_t> limit = {}, SetOperationOptions options = {});
    int64_t id() const { return id_; }
    const Ptr &anchor() const { return children()[0]; }
    const Ptr &recursion() const { return children()[1]; }
    std::optional<int32_t> limit() const { return limit_; }
    std::string node_name() const override { return "UnionLoop"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const int64_t id_; const std::optional<int32_t> limit_;
};
class UnionLoopRef final : public LeafNode, public MultiInstanceRelation {
public:
    UnionLoopRef(int64_t loop_id, Attributes output, bool accumulated);
    int64_t loop_id() const { return loop_id_; }
    bool accumulated() const { return accumulated_; }
    Attributes output() const override { return output_; }
    Ptr new_instance() const final;
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "UnionLoopRef"; }
    std::string verbose_string_with_operator_id(size_t max_fields = 25) const override;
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
    const int64_t loop_id_; const Attributes output_; const bool accumulated_;
};
class CTERelationDef final : public UnaryNode {
public:
    using OriginalPlanWithPredicates = std::pair<Ptr, Expressions>;
    CTERelationDef(Ptr child, int64_t id = new_id(), std::optional<OriginalPlanWithPredicates> original = {}, bool under_subquery = false);
    static int64_t new_id();
    int64_t id() const { return id_; }
    const std::optional<OriginalPlanWithPredicates> &original_plan_with_predicates() const { return original_; }
    bool under_subquery() const { return under_subquery_; }
    Attributes output() const override { return resolved() ? child()->output() : Attributes{}; }
    bool has_self_reference_as_cte_ref() const;
    bool has_self_reference_as_union_loop_ref() const;
    std::string node_name() const override { return "CTERelationDef"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    // Source Some((plan, predicates)) is not Iterable recursively; it is not
    // ordinary children/expressions and must not be rewritten implicitly.
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CTE}; }
private:
    const int64_t id_; const std::optional<OriginalPlanWithPredicates> original_; const bool under_subquery_;
    mutable std::once_flag cte_once_, loop_once_; mutable bool self_cte_ = false, self_loop_ = false;
};
class CTERelationRef final : public LeafNode, public MultiInstanceRelation {
public:
    CTERelationRef(int64_t cte_id, bool resolved, Attributes output, bool is_streaming, std::optional<Statistics> stats = {}, bool recursive = false);
    int64_t cte_id() const { return cte_id_; }
    bool recursive() const { return recursive_; }
    bool resolved() const override { return resolved_; }
    bool is_streaming() const override { return streaming_; }
    Attributes output() const override { return output_; }
    const std::optional<Statistics> &stats_opt() const { return stats_; }
    Ptr new_instance() const final;
    std::shared_ptr<const CTERelationRef> with_new_stats(std::optional<Statistics>) const;
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string node_name() const override { return "CTERelationRef"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {output_.begin(), output_.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CTE}; }
private:
    const int64_t cte_id_; const bool resolved_; const Attributes output_; const bool streaming_; const std::optional<Statistics> stats_; const bool recursive_;
};
class WithCTE final : public LogicalPlan {
public:
    using Definitions = std::vector<std::shared_ptr<const CTERelationDef>>;
    WithCTE(Ptr plan, Definitions cte_defs);
    const Ptr &plan() const { return children_.back(); }
    Definitions cte_defs() const;
    const Children &children() const final { return children_; }
    Attributes output() const override { return plan()->output(); }
    std::optional<int64_t> max_rows() const override { return plan()->max_rows(); }
    std::optional<int64_t> max_rows_per_partition() const override { return plan()->max_rows_per_partition(); }
    std::shared_ptr<const WithCTE> with_new_plan(Ptr) const;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_with_cte(*this); }
    std::string node_name() const override { return "WithCTE"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::CTE}; }
private: const Children children_;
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
        LogicalPlan::Children children;
        for (const auto &child : this->children()) children.push_back(std::make_shared<WithCTE>(child, definitions));
        return this->with_new_children(std::move(children));
    }
};
class UnresolvedWith final : public UnaryNode {
public:
    using Relations = std::vector<std::pair<std::string, std::shared_ptr<const SubqueryAlias>>>;
    UnresolvedWith(Ptr child, Relations cte_relations, bool allow_recursion = false);
    const Relations &cte_relations() const { return relations_; }
    bool allow_recursion() const { return allow_recursion_; }
    Attributes output() const override { return child()->output(); }
    std::vector<AnyPtr> inner_children() const override;
    std::string node_name() const override { return "UnresolvedWith"; }
    std::string simple_string(size_t max_fields = 25) const override;
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_WITH}; }
private: const Relations relations_; const bool allow_recursion_;
};
} // namespace cspark::catalyst
