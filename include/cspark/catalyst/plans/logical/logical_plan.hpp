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
#include "cspark/catalyst/plans/logical/analysis_helper.hpp"
#include "cspark/catalyst/plans/logical/stats_estimation/logical_plan_stats.hpp"
#include "cspark/catalyst/plans/logical/logical_plan_distinct_keys.hpp"
#include "cspark/catalyst/plans/logical/query_plan_constraints.hpp"
#include "cspark/catalyst/plans/logical/logical_plan_visitor.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include "cspark/catalyst/expressions/metadata_attribute.hpp"
#include "cspark/catalyst/expressions/binary_comparison.hpp"
#include <variant>
#include "cspark/catalyst/plans/alias_aware_output_expression.hpp"

namespace cspark::catalyst {
class LogicalPlan;
// Specializations are declared before the composed class so its virtual cache
// methods use real visitors rather than fixture specializations or dummy facts.
template<> class BasicStatsPlanVisitor<LogicalPlan> {
public:
    static Statistics visit(const LogicalPlan &,const StatisticsOptions &);
};
template<> class SizeInBytesOnlyStatsPlanVisitor<LogicalPlan> {
public:
    static Statistics visit(const LogicalPlan &,const StatisticsOptions &);
};
template<> class DistinctKeyVisitor<LogicalPlan> {
public:
    static DistinctKeys visit(const LogicalPlan &,const DistinctKeyOptions &);
};
class LogicalPlan : public AnalysisHelper<LogicalPlan>, public LogicalPlanStats<LogicalPlan>,
    public LogicalPlanDistinctKeys<LogicalPlan>, public QueryPlanConstraints<LogicalPlan> {
public:
    void Trace(cppgc::Visitor *visitor) const override {
        AnalysisHelper<LogicalPlan>::Trace(visitor);
        LogicalPlanStats<LogicalPlan>::Trace(visitor);
        LogicalPlanDistinctKeys<LogicalPlan>::Trace(visitor);
        QueryPlanConstraints<LogicalPlan>::Trace(visitor);
        logical_fields_.Trace(visitor);
    }
    using Resolver = AttributeSeq::Resolver;
    using Named = PlanningBorrow<const NamedExpression>;
    virtual Attributes metadata_output() const;
    PlanningBorrow<const AttributeReference> get_metadata_attribute_by_name_opt(const std::string &,const Resolver &) const;
    PlanningBorrow<const AttributeReference> get_metadata_attribute_by_name(const std::string &,const Resolver &) const;
    virtual bool is_streaming() const;
    virtual bool resolved() const;
    virtual bool children_resolved() const;
    virtual std::optional<int64_t> max_rows() const { return {}; }
    virtual std::optional<int64_t> max_rows_per_partition() const { return max_rows(); }
    virtual Named resolve_children(const std::vector<std::string> &,const Resolver &) const;
    virtual Named resolve(const std::vector<std::string> &,const Resolver &) const;
    Named resolve_quoted(const std::string &,const Resolver &) const;
    Attributes resolve_schema(const PlanSchema &,const Resolver &) const;
    virtual void refresh() const;
    bool same_output(const LogicalPlan &) const;
    std::string verbose_string_with_suffix(size_t) const override;
    // Source LogicalPlanVisitor's final generic pattern case. Concrete listed
    // nodes select their exact typed case instead of silently using a default.
    virtual void dispatch(LogicalPlanVisitorDispatch &visitor) const { visitor.visit_default(*this); }
    inline static const TreeNodeTag<int64_t> plan_id_tag{"plan_id"};
    inline static const TreeNodeTag<std::monostate> is_metadata_col_tag{"is_metadata_col"};
protected:
    LogicalPlan(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : AnalysisHelper<LogicalPlan>(access, std::move(origin)),
          logical_fields_(std::tuple<std::optional<bool>, std::optional<bool>,
              std::optional<AttributeSeqStored>, std::optional<AttributeSeqStored>,
              std::optional<AttributeSeqStored>, std::optional<AttributeSeqStored>>{}) {
    }
    std::string state_prefix() const override;
private:
    AttributeSeq child_attributes() const;
    AttributeSeq child_metadata_attributes() const;
    AttributeSeq output_attributes() const;
    AttributeSeq output_metadata_attributes() const;
    mutable PlanningFields<std::optional<bool>, std::optional<bool>, std::optional<AttributeSeqStored>,
        std::optional<AttributeSeqStored>, std::optional<AttributeSeqStored>, std::optional<AttributeSeqStored>> logical_fields_;
};
class LeafNode : public LeafLike<LogicalPlan> {
public:
    AttributeSet produced_attributes() const override { return output_set(); }
    virtual Statistics compute_stats(const StatisticsOptions &) const;
protected:
    LeafNode(PlanningOwnerAccess &access, PreparedOrigin &&origin, LeafLike<LogicalPlan>::PreparedChildren &&children) noexcept
        : LeafLike(access, std::move(origin), std::move(children)) {}
};
class UnaryNode : public UnaryLike<LogicalPlan> {
public:
    using EqualityFactory = ConstraintOptions::EqualityFactory;
protected:
    UnaryNode(PlanningOwnerAccess &access, PreparedOrigin &&origin, UnaryLike<LogicalPlan>::PreparedChildren &&children) noexcept
        : UnaryLike(access, std::move(origin), std::move(children)) {}
    ExpressionSet compute_valid_constraints(const ConstraintOptions &options) const override { return child()->constraints(options); }
    ExpressionSet get_all_valid_constraints(const std::vector<Named> &,const ConstraintOptions &,const EqualityFactory &) const;
};
class OrderPreservingUnaryNode : public AliasAwareQueryOutputOrdering<UnaryNode> {
protected:
    OrderPreservingUnaryNode(PlanningOwnerAccess &access, PreparedOrigin &&origin,
            UnaryLike<LogicalPlan>::PreparedChildren &&children, AliasProjectionOptions options) noexcept
        : AliasAwareQueryOutputOrdering(access, std::move(origin), options, std::move(children)) {}
    std::vector<Named> output_expressions() const override {
        const auto attrs = child()->output();
        return {attrs.begin(),attrs.end()};
    }
    SortOrder::Ordering ordering_expressions() const override { return child()->output_ordering(); }
};
class BinaryNode : public BinaryLike<LogicalPlan> {
protected:
    BinaryNode(PlanningOwnerAccess &access, PreparedOrigin &&origin, BinaryLike<LogicalPlan>::PreparedChildren &&children) noexcept
        : BinaryLike(access, std::move(origin), std::move(children)) {}
};
// Scala trait composition retains the actual leaf/unary/binary family. The
// resolver is passed explicitly from the query configuration snapshot.
class ExposesMetadataColumnsBase {
public:
    virtual ~ExposesMetadataColumnsBase() = default;
    virtual LogicalPlan::Ptr with_metadata_columns() const = 0;
};
template<class PlanBase> class ExposesMetadataColumns : public PlanBase, public ExposesMetadataColumnsBase {
public:
    virtual LogicalPlan::Ptr with_metadata_columns() const override = 0;
protected:
    using PlanBase::PlanBase;
    std::vector<PlanningBorrow<const AttributeReference>> metadata_output_without_conflicts(
        const std::vector<PlanningBorrow<const AttributeReference>> &metadata, const LogicalPlan::Resolver &resolver,
        bool rename_on_conflict = true) const {
        auto access = CurrentAccess::get();
        std::vector<PlanningBorrow<const AttributeReference>> from_output;
        for (const auto &attribute : this->output()) {
            if (MetadataColumnHelper(attribute).is_metadata_col()) {
                auto reference = access.template cast<const AttributeReference>(attribute);
                if (!reference) throw std::logic_error("metadata output requires AttributeReference");
                from_output.push_back(std::move(reference));
            }
        }
        if (!from_output.empty()) return from_output;
        const auto output = this->output_set();
        const auto output_values = output.iterator();
        auto conflict = [&](const std::string &name) {
            return std::any_of(output_values.begin(), output_values.end(),[&](const AttributePtr &a) { return resolver(name,a->name()); });
        };
        std::vector<PlanningBorrow<const AttributeReference>> result;
        for (const auto &attribute : metadata) {
            auto name = attribute->name();
            if (!conflict(name)) result.push_back(attribute);
            else if (rename_on_conflict) {
                do { name = '_' + name; } while (conflict(name));
                result.push_back(access.template cast<const AttributeReference>(attribute->with_name(std::move(name))));
            }
        }
        return result;
    }
};
class OneRowRelation final : public LeafNode {
private:
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; };
    friend struct NodeFactory<OneRowRelation>;
    static GCArgs prepare(PlanningOwnerAccess &access) {
        auto origin = capture_origin();
        auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
        return {std::move(origin), std::move(children)};
    }
public:
    OneRowRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNode(access, std::move(args.origin), std::move(args.children)) {}
    Attributes output() const override { return {}; }
    std::optional<int64_t> max_rows() const override { return 1; }
    Statistics compute_stats(const StatisticsOptions &) const override { return Statistics(1); }
    std::string node_name() const override { return "OneRowRelation"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override { return {}; }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("OneRowRelation expression arity");
        auto access = CurrentAccess::get();
        return NodeFactory<OneRowRelation>::make(access);
    }
    Ptr copy_with_children(Children) const override { auto access = CurrentAccess::get();
        return NodeFactory<OneRowRelation>::make(access); }
    bool same_parameters(const LogicalPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
};
// basicLogicalOperators.scala: explicit operator permission, not a name whitelist.
class SupportsNonDeterministicExpression {
public:
    virtual ~SupportsNonDeterministicExpression() = default;
    virtual bool allow_non_deterministic_expression() const = 0;
};
} // namespace cspark::catalyst
