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
#include "lemo/catalyst/expressions/lateral_subquery.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/plans/join_types.hpp"
#include "lemo/catalyst/plans/logical/planning_native_hints.hpp"
#include <tuple>
#include "lemo/catalyst/plans/physical/partitioning.hpp"
#include "lemo/catalyst/identifiers.hpp"

namespace lemo::sql::internal { class SQLConf; }
namespace lemo::catalyst {
class AggregateSupportAdapter;
class ProjectSchemaExpressionDescription;
class Project final : public OrderPreservingUnaryNode {
private:
    struct GCArgs;
public:
    using Named = LogicalPlan::Named;
    using ProjectList = std::vector<Named>;
    Project(PlanningOwnerAccess &, GCArgs &&) noexcept;
    static PlanningBorrow<const Project> match_schema(PlanningOwnerAccess &, Ptr, const PlanSchema &, std::shared_ptr<sql::internal::SQLConf>,
        PlanningBorrow<const ProjectSchemaExpressionDescription> = {});
    auto project_list() const { return this->member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { OrderPreservingUnaryNode::Trace(visitor); fields_.Trace(visitor); }
    AliasProjectionOptions projection_options() const { return alias_projection_options(); }
    Attributes output() const override;
    Attributes metadata_output() const override;
    bool resolved() const override;
    std::optional<int64_t> max_rows() const override { return child()->max_rows(); }
    std::optional<int64_t> max_rows_per_partition() const override { return child()->max_rows_per_partition(); }
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_project(*this); }
    inline static const TreeNodeTag<Attributes> hidden_output_tag{"hidden_output"};
    std::string node_name() const override { return "Project"; }
    std::string arg_string(int32_t fields) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    std::vector<Named> output_expressions() const override { auto list = project_list(); return {list.begin(), list.end()}; }
    Expressions expression_arguments() const override { return {project_list().begin(),project_list().end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::PROJECT}; }
    Ptr do_canonicalize() const override;
    ExpressionSet compute_valid_constraints(const ConstraintOptions &options) const override {
        return get_all_valid_constraints(output_expressions(),options,options.null_safe_equality);
    }
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<std::vector<cppgc::Member<const NamedExpression>>, std::optional<bool>> fields;
        AliasProjectionOptions options;
    };
    friend struct NodeFactory<Project>;
    static GCArgs prepare(PlanningOwnerAccess &, ProjectList, Ptr, AliasProjectionOptions = {});
    mutable PlanningFields<std::vector<cppgc::Member<const NamedExpression>>, std::optional<bool>> fields_;
};
class Filter final : public OrderPreservingUnaryNode, public PredicateHelper {
private:
    struct GCArgs;
public:
    Filter(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Expression::Ptr condition() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { OrderPreservingUnaryNode::Trace(visitor); fields_.Trace(visitor); }
    AliasProjectionOptions projection_options() const { return alias_projection_options(); }
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override;
    std::optional<int64_t> max_rows_per_partition() const override;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_filter(*this); }
    std::string node_name() const override { return "Filter"; }
    std::string arg_string(int32_t fields) const override { return condition()->simple_string(fields); }
    std::string code_arguments() const override { return condition()->as_code()+','+child()->as_code(); }
    JsonFields json_fields() const override { return {{"condition",condition()->to_json()},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {condition()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &other) const override { return condition()->fast_equals(*static_cast<const Filter &>(other).condition()); }
    size_t parameter_hash() const override { return condition()->hash_code(); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::FILTER}; }
    ExpressionSet compute_valid_constraints(const ConstraintOptions &) const override;
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const Expression>> fields;
        AliasProjectionOptions options;
    };
    friend struct NodeFactory<Filter>;
    static GCArgs prepare(PlanningOwnerAccess &, Expression::Ptr, Ptr, AliasProjectionOptions = {});
    PlanningFields<cppgc::Member<const Expression>> fields_;
};
class SubqueryAlias final:public OrderPreservingUnaryNode {
private:
    struct GCArgs;
public:
    SubqueryAlias(PlanningOwnerAccess &, GCArgs &&) noexcept;
    AliasIdentifier identifier() const { return AliasIdentifier(fields_.get<0>(), fields_.get<1>()); }
    const std::string &alias() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { OrderPreservingUnaryNode::Trace(visitor); fields_.Trace(visitor); }
    static std::string generate_subquery_name(const std::string&suffix=""){return "__auto_generated_subquery_name"+suffix;}
    Attributes output()const override;
    Attributes metadata_output()const override;
    std::optional<int64_t>max_rows()const override{return child()->max_rows();}
    std::string node_name()const override{return "SubqueryAlias";}
    std::string arg_string(int32_t)const override{return identifier().to_string();}
    std::string code_arguments()const override{return identifier().to_string()+','+child()->as_code();}
    JsonFields json_fields()const override;
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions)const override;
    Ptr copy_with_children(Children)const override;
    bool same_parameters(const LogicalPlan&p)const override{return identifier()==static_cast<const SubqueryAlias&>(p).identifier();}
    size_t parameter_hash()const override{return identifier().hash_code();}
    std::vector<TreePattern>node_patterns()const final{return {TreePattern::SUBQUERY_ALIAS};}
    Ptr do_canonicalize()const override{return child()->canonicalized();}
private:
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<std::string, std::vector<std::string>> fields;
        AliasProjectionOptions options;
    };
    friend struct NodeFactory<SubqueryAlias>;
    static GCArgs prepare(PlanningOwnerAccess &, AliasIdentifier, Ptr, AliasProjectionOptions = {});
    static GCArgs prepare(PlanningOwnerAccess &, std::vector<std::string>, Ptr, AliasProjectionOptions = {});
    static GCArgs prepare(PlanningOwnerAccess &access, std::string name, Ptr child, AliasProjectionOptions options = {}) {
        return prepare(access, AliasIdentifier(std::move(name)), std::move(child), options);
    }
    static GCArgs prepare(PlanningOwnerAccess &access, std::string name, std::string database, Ptr child, AliasProjectionOptions options = {}) {
        return prepare(access, AliasIdentifier(std::move(name), {std::move(database)}), std::move(child), options);
    }
    PlanningFields<std::string, std::vector<std::string>> fields_;
};
class Distinct final:public UnaryNode {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; };
    friend struct NodeFactory<Distinct>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child) {
        Children raw_children{std::move(child)};
        auto origin = capture_origin();
        return {std::move(origin), UnaryLike<LogicalPlan>::prepare_children(access, std::move(raw_children))};
    }
public:
    Distinct(PlanningOwnerAccess &access, GCArgs &&args) noexcept : UnaryNode(access, std::move(args.origin), std::move(args.children)) {}
    Attributes output()const override{return child()->output();}
    std::optional<int64_t>max_rows()const override{return child()->max_rows();}
    void dispatch(LogicalPlanVisitorDispatch&v)const override{v.visit_distinct(*this);}
    std::string node_name()const override{return "Distinct";}
    std::string arg_string(int32_t)const override{return {};}
    std::string code_arguments()const override{return child()->as_code();}
    JsonFields json_fields()const override{return {{"child",child()->to_json()}};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions e)const override{if(!e.empty())throw std::invalid_argument("Distinct has no expressions");auto access = CurrentAccess::get();return NodeFactory<Distinct>::make(access, child());}
    Ptr copy_with_children(Children c)const override{auto access = CurrentAccess::get();return NodeFactory<Distinct>::make(access, c.at(0));}
    bool same_parameters(const LogicalPlan&)const override{return true;}
    size_t parameter_hash()const override{return 0;}
    std::vector<TreePattern>node_patterns()const final{return {TreePattern::DISTINCT_LIKE};}
};
class Deduplicate final : public UnaryNode {
private:
    using StoredKeys = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; std::tuple<StoredKeys> fields; };
    friend struct NodeFactory<Deduplicate>;
    static GCArgs prepare(PlanningOwnerAccess &, Attributes, Ptr);
public:
    Deduplicate(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Attributes keys() const { auto access = CurrentAccess::get(); return FieldRead<StoredKeys>::read(access, fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override { return child()->max_rows(); }
    std::string node_name() const override { return "Deduplicate"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto values=keys();return {values.begin(),values.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get();return NodeFactory<Deduplicate>::make(access, keys(),children.at(0)); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::DISTINCT_LIKE}; }
private:
    PlanningFields<StoredKeys> fields_;
};
// Source planning descriptor only; no streaming state or execution stage.
class DeduplicateWithinWatermark final : public UnaryNode {
private:
    using StoredKeys = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; std::tuple<StoredKeys> fields; };
    friend struct NodeFactory<DeduplicateWithinWatermark>;
    static GCArgs prepare(PlanningOwnerAccess &, Attributes, Ptr);
public:
    DeduplicateWithinWatermark(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Attributes keys() const { auto access = CurrentAccess::get(); return FieldRead<StoredKeys>::read(access, fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    AttributeSet references() const override;
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override { return child()->max_rows(); }
    std::string node_name() const override { return "DeduplicateWithinWatermark"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto values=keys();return {values.begin(),values.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { auto access = CurrentAccess::get();return NodeFactory<DeduplicateWithinWatermark>::make(access, keys(),children.at(0)); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::DISTINCT_LIKE}; }
private:
    PlanningFields<StoredKeys> fields_;
};
struct SetOperationOptions {
    bool lazy_output = true;
    bool use_current_conf = true;
    SetOperationOptions() = default;
    SetOperationOptions(bool value) : lazy_output(value), use_current_conf(false) {}
    std::optional<bool> override_value() const { return use_current_conf ? std::nullopt : std::optional<bool>(lazy_output); }
    static SetOperationOptions from_override(std::optional<bool> value) { return value ? SetOperationOptions(*value) : SetOperationOptions{}; }
    bool use_lazy_output() const;
};
// Shared source abstraction for UNION ALL and recursive UnionLoop metadata.
// This base owns no recursive-CTE execution policy.
class UnionBase : public LogicalPlan {
public:
    auto children() const -> PlanningChildrenView<const LogicalPlan> final { return this->member_view(fields_.get<0>()); }
    Attributes output() const override;
    Attributes metadata_output() const override { return {}; }
    SetOperationOptions options() const { return SetOperationOptions::from_override(fields_.get<1>()); }
    void Trace(cppgc::Visitor *visitor) const override { LogicalPlan::Trace(visitor); fields_.Trace(visitor); }
protected:
    using PreparedChildren = std::vector<cppgc::Member<const LogicalPlan>>;
    static PreparedChildren prepare_children(PlanningOwnerAccess &, Children);
    UnionBase(PlanningOwnerAccess &, PreparedOrigin &&, PreparedChildren &&, SetOperationOptions) noexcept;
    Expressions expression_arguments() const override { return {}; }
    ExpressionSet compute_valid_constraints(const ConstraintOptions &) const override;
private:
    mutable PlanningFields<PreparedChildren, std::optional<bool>, std::optional<std::vector<cppgc::Member<const Attribute>>>> fields_;
};
class Union final : public UnionBase {
private:
    struct GCArgs {
        PreparedOrigin origin;
        PreparedChildren children;
        SetOperationOptions options;
        std::tuple<bool, bool, std::optional<bool>> fields;
    };
    friend struct NodeFactory<Union>;
    static GCArgs prepare(PlanningOwnerAccess &, Children, bool = false, bool = false, SetOperationOptions = {});
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr left, Ptr right, SetOperationOptions options = {}) {
        return prepare(access, Children{std::move(left), std::move(right)}, false, false, options);
    }
public:
    Union(PlanningOwnerAccess &, GCArgs &&) noexcept;
    bool by_name() const { return fields_.get<0>(); }
    bool allow_missing_col() const { return fields_.get<1>(); }
    bool duplicate_resolved() const;
    bool resolved() const override;
    static Attributes merge_child_outputs(const std::vector<Attributes> &);
    AttributeSet incompatible_pushdown_attributes() const;
    std::optional<int64_t> max_rows() const override;
    std::optional<int64_t> max_rows_per_partition() const override;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_union(*this); }
    std::string node_name() const override { return "Union"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        return NodeFactory<Union>::make(access, std::move(children), by_name(), allow_missing_col(), options());
    }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override { return static_cast<size_t>(by_name()) | (static_cast<size_t>(allow_missing_col())<<1); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNION}; }
public:
    void Trace(cppgc::Visitor *visitor) const override { UnionBase::Trace(visitor); fields_.Trace(visitor); }
private:
    mutable PlanningFields<bool, bool, std::optional<bool>> fields_;
};
struct PartitionExpressionOptions { int32_t num_shuffle_partitions=200; };
class PartitionExpressionOptionsStored {
    friend struct FieldCodec<PartitionExpressionOptions>;
    friend struct FieldRead<PartitionExpressionOptionsStored>;
    explicit PartitionExpressionOptionsStored(int32_t value) noexcept : fields_(std::tuple<int32_t>(value)) {}
public:
    PartitionExpressionOptionsStored(PartitionExpressionOptionsStored &&) noexcept = default;
    PartitionExpressionOptionsStored(const PartitionExpressionOptionsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
private:
    PlanningFields<int32_t> fields_;
};
template<> struct PlanningFieldTraits<PartitionExpressionOptionsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const PartitionExpressionOptionsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const PartitionExpressionOptionsStored &) { (void)access.frame_stamp(); }
};
template<> struct FieldCodec<PartitionExpressionOptions> {
    using Stored = PartitionExpressionOptionsStored;
    static Stored store(PlanningOwnerAccess &access, PartitionExpressionOptions value) {
        (void)access.frame_stamp(); return Stored(value.num_shuffle_partitions);
    }
};
template<> struct FieldRead<PartitionExpressionOptionsStored> {
    using Local = PartitionExpressionOptions;
    static Local read(PlanningOwnerAccess &access, const PartitionExpressionOptionsStored &value) {
        (void)access.frame_stamp(); return {value.fields_.get<0>()};
    }
};

class RepartitionOperation : public UnaryNode {
public:
    virtual bool shuffle() const=0;
    virtual int32_t num_partitions() const=0;
    virtual PartitioningPtr partitioning() const=0;
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const final { return child()->max_rows(); }
protected:
    RepartitionOperation(PlanningOwnerAccess &access,PreparedOrigin &&origin,UnaryLike<LogicalPlan>::PreparedChildren &&children) noexcept:UnaryNode(access,std::move(origin),std::move(children)) {}
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::REPARTITION_OPERATION}; }
};
class Repartition final : public RepartitionOperation {
private:
    struct GCArgs { PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<int32_t,bool> fields; };
    friend struct NodeFactory<Repartition>;
    static GCArgs prepare(PlanningOwnerAccess &,int32_t,bool,Ptr);
public:
    Repartition(PlanningOwnerAccess &,GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *v) const override { RepartitionOperation::Trace(v);fields_.Trace(v); }
    int32_t num_partitions() const override { return fields_.get<0>(); }
    bool shuffle() const override { return fields_.get<1>(); }
    PartitioningPtr partitioning() const override;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_repartition(*this); }
    std::string node_name() const override { return "Repartition"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(0)+','+child()->as_code(); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<Repartition>::make(planning_access,num_partitions(),shuffle(),children.at(0)); }(); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override { return std::hash<int32_t>{}(num_partitions())^static_cast<size_t>(shuffle()); }
private:PlanningFields<int32_t,bool> fields_;
};
class HasPartitionExpressions {
public:
    virtual ~HasPartitionExpressions()=default;
    virtual Expression::Children partition_expressions() const=0;
    virtual std::optional<int32_t> opt_num_partitions() const=0;
    virtual std::optional<int64_t> opt_advisory_partition_size() const=0;
    int32_t num_partitions() const { return partition_fields_.get<0>(); }
    PartitionExpressionOptions partition_expression_options() const { return {partition_fields_.get<1>()}; }
protected:
    HasPartitionExpressions(int32_t count,PartitionExpressionOptions options) noexcept:partition_fields_(std::tuple<int32_t,int32_t>{count,options.num_shuffle_partitions}) {}
    PartitioningPtr compute_partitioning() const;
    void check_partition_options() const;
    bool same_partition_expression_parameters(const HasPartitionExpressions &) const;
    size_t partition_expression_parameter_hash() const;
private:PlanningFields<int32_t,int32_t> partition_fields_;
};
class RepartitionByExpression final : public RepartitionOperation, public HasPartitionExpressions {
private:
    using StoredExpressions=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;int32_t count;PartitionExpressionOptions options;std::tuple<StoredExpressions,std::optional<int32_t>,std::optional<int64_t>,cppgc::Member<const Partitioning>> fields; };
    friend struct NodeFactory<RepartitionByExpression>;
    static GCArgs prepare(PlanningOwnerAccess &,Expressions,Ptr,std::optional<int32_t>,std::optional<int64_t> = {},PartitionExpressionOptions = {});
public:
    RepartitionByExpression(PlanningOwnerAccess &,GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *v) const override { RepartitionOperation::Trace(v);fields_.Trace(v); }

    int32_t num_partitions() const override { return HasPartitionExpressions::num_partitions(); }
    bool shuffle() const override { return true; }
    Expressions partition_expressions() const override { auto access=CurrentAccess::get();return FieldRead<StoredExpressions>::read(access,fields_.get<0>()); }
    std::optional<int32_t> opt_num_partitions() const override { return fields_.get<1>(); }
    std::optional<int64_t> opt_advisory_partition_size() const override { return fields_.get<2>(); }
    PartitioningPtr partitioning() const override { auto access=CurrentAccess::get();return access.local(fields_.get<3>()); }
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_repartition_by_expr(*this); }
    std::string node_name() const override { return "RepartitionByExpression"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return partition_expressions(); }
    Ptr copy_with_expressions(Expressions expressions) const override;
    Ptr copy_with_children(Children children) const override;
    bool same_parameters(const LogicalPlan &other) const override { return same_partition_expression_parameters(static_cast<const RepartitionByExpression &>(other)); }
    size_t parameter_hash() const override { return partition_expression_parameter_hash(); }
private:
    PlanningFields<StoredExpressions,std::optional<int32_t>,std::optional<int64_t>,cppgc::Member<const Partitioning>> fields_;
};

class RebalancePartitions final : public UnaryNode, public HasPartitionExpressions {
private:
    using StoredExpressions=std::vector<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;int32_t count;PartitionExpressionOptions options;std::tuple<StoredExpressions,std::optional<int32_t>,std::optional<int64_t>,cppgc::Member<const Partitioning>> fields; };
    friend struct NodeFactory<RebalancePartitions>;
    static GCArgs prepare(PlanningOwnerAccess &,Expressions,Ptr,std::optional<int32_t> = {},std::optional<int64_t> = {},PartitionExpressionOptions = {});
public:
    RebalancePartitions(PlanningOwnerAccess &,GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *v) const override { UnaryNode::Trace(v);fields_.Trace(v); }

    Expressions partition_expressions() const override { auto access=CurrentAccess::get();return FieldRead<StoredExpressions>::read(access,fields_.get<0>()); }
    std::optional<int32_t> opt_num_partitions() const override { return fields_.get<1>(); }
    std::optional<int64_t> opt_advisory_partition_size() const override { return fields_.get<2>(); }
    PartitioningPtr partitioning() const { auto access=CurrentAccess::get();return access.local(fields_.get<3>()); }
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override { return child()->max_rows(); }
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_rebalance_partitions(*this); }
    std::string node_name() const override { return "RebalancePartitions"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return partition_expressions(); }
    Ptr copy_with_expressions(Expressions expressions) const override;
    Ptr copy_with_children(Children children) const override;
    bool same_parameters(const LogicalPlan &other) const override { return same_partition_expression_parameters(static_cast<const RebalancePartitions &>(other)); }
    size_t parameter_hash() const override { return partition_expression_parameter_hash(); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::REBALANCE_PARTITIONS}; }
private:
    PlanningFields<StoredExpressions,std::optional<int32_t>,std::optional<int64_t>,cppgc::Member<const Partitioning>> fields_;
};
class SetOperation:public BinaryNode {
public:
    bool duplicate_resolved()const{return left()->output_set().intersect(right()->output_set()).empty();}
    bool resolved()const override;
protected:
    SetOperation(PlanningOwnerAccess &access,PreparedOrigin &&origin,BinaryLike<LogicalPlan>::PreparedChildren &&children) noexcept
        :BinaryNode(access,std::move(origin),std::move(children)),set_fields_(std::tuple<std::optional<bool>>{}) {}
    ExpressionSet left_constraints(const ConstraintOptions&o)const{return left()->constraints(o);}
    ExpressionSet right_constraints(const ConstraintOptions&)const;
public:
    void Trace(cppgc::Visitor *visitor) const override { BinaryNode::Trace(visitor);set_fields_.Trace(visitor); }
private:mutable PlanningFields<std::optional<bool>> set_fields_;
};
class Intersect final:public SetOperation {
private:
    using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin;BinaryLike<LogicalPlan>::PreparedChildren children;std::tuple<bool,std::optional<bool>,std::optional<StoredOutput>> fields; };
    friend struct NodeFactory<Intersect>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr left,Ptr right,bool is_all,SetOperationOptions options={}) {
        Children raw_children{std::move(left),std::move(right)};auto origin=capture_origin();auto children=BinaryLike<LogicalPlan>::prepare_children(access,std::move(raw_children));
        return {std::move(origin),std::move(children),{is_all,options.override_value(),std::nullopt}};
    }
public:
    Intersect(PlanningOwnerAccess &access,GCArgs &&args) noexcept:SetOperation(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { SetOperation::Trace(visitor);fields_.Trace(visitor); }
    bool is_all()const{return fields_.get<0>();}
    SetOperationOptions options()const{return SetOperationOptions::from_override(fields_.get<1>());}
    Attributes output()const override;
    Attributes metadata_output()const override{return {};}
    std::optional<int64_t>max_rows()const override;
    void dispatch(LogicalPlanVisitorDispatch&v)const override{v.visit_intersect(*this);}
    std::string node_name()const override{return is_all()?"Intersect All":"Intersect";}
    std::string arg_string(int32_t)const override{return is_all()?"true":"false";}
    std::string code_arguments()const override{return left()->as_code()+','+right()->as_code()+','+arg_string(0);}
    JsonFields json_fields()const override{return {{"left",left()->to_json()},{"right",right()->to_json()},{"isAll",is_all()?"true":"false"}};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions e)const override;
    Ptr copy_with_children(Children c)const override{auto access=CurrentAccess::get();return NodeFactory<Intersect>::make(access,c.at(0),c.at(1),is_all(),options());}
    bool same_parameters(const LogicalPlan&p)const override{return is_all()==static_cast<const Intersect&>(p).is_all();}
    size_t parameter_hash()const override{return fields_.get<0>();}
    std::vector<TreePattern>node_patterns()const final{return {TreePattern::INTERSECT};}
    ExpressionSet compute_valid_constraints(const ConstraintOptions&o)const override{return left_constraints(o).concat(right_constraints(o).iterator());}
private:
    Attributes compute_output()const;
    mutable PlanningFields<bool,std::optional<bool>,std::optional<StoredOutput>> fields_;
};
class Except final:public SetOperation {
private:
    using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin;BinaryLike<LogicalPlan>::PreparedChildren children;std::tuple<bool,std::optional<bool>,std::optional<StoredOutput>> fields; };
    friend struct NodeFactory<Except>;
    static GCArgs prepare(PlanningOwnerAccess &access,Ptr left,Ptr right,bool is_all,SetOperationOptions options={}) {
        Children raw_children{std::move(left),std::move(right)};auto origin=capture_origin();auto children=BinaryLike<LogicalPlan>::prepare_children(access,std::move(raw_children));
        return {std::move(origin),std::move(children),{is_all,options.override_value(),std::nullopt}};
    }
public:
    Except(PlanningOwnerAccess &access,GCArgs &&args) noexcept:SetOperation(access,std::move(args.origin),std::move(args.children)),fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { SetOperation::Trace(visitor);fields_.Trace(visitor); }
    bool is_all()const{return fields_.get<0>();}
    SetOperationOptions options()const{return SetOperationOptions::from_override(fields_.get<1>());}
    Attributes output()const override;
    Attributes metadata_output()const override{return {};}
    std::optional<int64_t>max_rows()const override{return left()->max_rows();}
    void dispatch(LogicalPlanVisitorDispatch&v)const override{v.visit_except(*this);}
    std::string node_name()const override{return is_all()?"Except All":"Except";}
    std::string arg_string(int32_t)const override{return is_all()?"true":"false";}
    std::string code_arguments()const override{return left()->as_code()+','+right()->as_code()+','+arg_string(0);}
    JsonFields json_fields()const override{return {{"left",left()->to_json()},{"right",right()->to_json()},{"isAll",is_all()?"true":"false"}};}
protected:
    Expressions expression_arguments()const override{return {};}
    Ptr copy_with_expressions(Expressions e)const override;
    Ptr copy_with_children(Children c)const override{auto access=CurrentAccess::get();return NodeFactory<Except>::make(access,c.at(0),c.at(1),is_all(),options());}
    bool same_parameters(const LogicalPlan&p)const override{return is_all()==static_cast<const Except&>(p).is_all();}
    size_t parameter_hash()const override{return fields_.get<0>();}
    std::vector<TreePattern>node_patterns()const final{return {TreePattern::EXCEPT};}
    ExpressionSet compute_valid_constraints(const ConstraintOptions&o)const override{return left_constraints(o);}
private:
    mutable PlanningFields<bool,std::optional<bool>,std::optional<StoredOutput>> fields_;
};
class Join final : public BinaryNode, public PredicateHelper {
private:
    using StoredCondition=std::optional<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin;BinaryLike<LogicalPlan>::PreparedChildren children;std::tuple<cppgc::Member<const JoinType>,StoredCondition,QualifiedNative<JoinHint>,std::optional<bool>> fields; };
    friend struct NodeFactory<Join>;
    static GCArgs prepare(PlanningOwnerAccess &,Ptr,Ptr,JoinType::Ptr,std::optional<Expression::Ptr> = {},JoinHint = JoinHint::NONE);
public:
    Join(PlanningOwnerAccess &,GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { BinaryNode::Trace(visitor);fields_.Trace(visitor); }
    JoinType::Ptr join_type() const { auto access=CurrentAccess::get();return access.local(fields_.get<0>()); }
    std::optional<Expression::Ptr> condition() const { auto access=CurrentAccess::get();return FieldRead<StoredCondition>::read(access,fields_.get<1>()); }
    const JoinHint &hint() const { return fields_.get<2>().get(); }
    static Attributes compute_output(const JoinType::Ptr &,Attributes,Attributes);
    Attributes output() const override { return compute_output(join_type(),left()->output(),right()->output()); }
    Attributes metadata_output() const override;
    std::optional<int64_t> max_rows() const override;
    bool duplicate_resolved() const;
    bool resolved_except_natural() const;
    bool resolved() const override;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_join(*this); }
    std::string node_name() const override { return "Join"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto value=condition();return value ? Expressions{*value} : Expressions{}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override;
    Ptr do_canonicalize() const override;
    ExpressionSet compute_valid_constraints(const ConstraintOptions &) const override;
private:
    mutable PlanningFields<cppgc::Member<const JoinType>,StoredCondition,QualifiedNative<JoinHint>,std::optional<bool>> fields_;
};
class GlobalLimit final : public UnaryNode {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; std::tuple<cppgc::Member<const Expression>> fields; };
    friend struct NodeFactory<GlobalLimit>;
    static GCArgs prepare(PlanningOwnerAccess &, Expression::Ptr, Ptr);
public:
    GlobalLimit(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Expression::Ptr limit_expr() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_global_limit(*this); }
    std::string node_name() const override { return "GlobalLimit"; }
    std::string arg_string(int32_t fields) const override { return limit_expr()->simple_string(fields); }
    std::string code_arguments() const override { return limit_expr()->as_code()+','+child()->as_code(); }
    JsonFields json_fields() const override { return {{"limitExpr",limit_expr()->to_json()},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {limit_expr()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &other) const override { return limit_expr()->fast_equals(*static_cast<const GlobalLimit &>(other).limit_expr()); }
    size_t parameter_hash() const override { return limit_expr()->hash_code(); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LIMIT}; }
private:
    PlanningFields<cppgc::Member<const Expression>> fields_;
};
class LocalLimit final : public OrderPreservingUnaryNode {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; AliasProjectionOptions options; std::tuple<cppgc::Member<const Expression>> fields; };
    friend struct NodeFactory<LocalLimit>;
    static GCArgs prepare(PlanningOwnerAccess &, Expression::Ptr, Ptr, AliasProjectionOptions = {});
public:
    LocalLimit(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Expression::Ptr limit_expr() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { OrderPreservingUnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows_per_partition() const override;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_local_limit(*this); }
    std::string node_name() const override { return "LocalLimit"; }
    std::string arg_string(int32_t fields) const override { return limit_expr()->simple_string(fields); }
    std::string code_arguments() const override { return limit_expr()->as_code()+','+child()->as_code(); }
    JsonFields json_fields() const override { return {{"limitExpr",limit_expr()->to_json()},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {limit_expr()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &other) const override { return limit_expr()->fast_equals(*static_cast<const LocalLimit &>(other).limit_expr()); }
    size_t parameter_hash() const override { return limit_expr()->hash_code(); }
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LIMIT}; }
private:
    PlanningFields<cppgc::Member<const Expression>> fields_;
};
class Offset final : public OrderPreservingUnaryNode {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; AliasProjectionOptions options; std::tuple<cppgc::Member<const Expression>> fields; };
    friend struct NodeFactory<Offset>;
    static GCArgs prepare(PlanningOwnerAccess &, Expression::Ptr, Ptr, AliasProjectionOptions = {});
public:
    Offset(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Expression::Ptr offset_expr() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { OrderPreservingUnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_offset(*this); }
    std::string node_name() const override { return "Offset"; }
    std::string arg_string(int32_t fields) const override { return offset_expr()->simple_string(fields); }
    std::string code_arguments() const override { return offset_expr()->as_code()+','+child()->as_code(); }
    JsonFields json_fields() const override { return {{"offsetExpr",offset_expr()->to_json()},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {offset_expr()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &other) const override { return offset_expr()->fast_equals(*static_cast<const Offset &>(other).offset_expr()); }
    size_t parameter_hash() const override { return offset_expr()->hash_code(); }
private:
    PlanningFields<cppgc::Member<const Expression>> fields_;
};
class Tail final : public OrderPreservingUnaryNode {
private:
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; AliasProjectionOptions options; std::tuple<cppgc::Member<const Expression>> fields; };
    friend struct NodeFactory<Tail>;
    static GCArgs prepare(PlanningOwnerAccess &, Expression::Ptr, Ptr, AliasProjectionOptions = {});
public:
    Tail(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Expression::Ptr limit_expr() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { OrderPreservingUnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_tail(*this); }
    std::string node_name() const override { return "Tail"; }
    std::string arg_string(int32_t fields) const override { return limit_expr()->simple_string(fields); }
    std::string code_arguments() const override { return limit_expr()->as_code()+','+child()->as_code(); }
    JsonFields json_fields() const override { return {{"limitExpr",limit_expr()->to_json()},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {limit_expr()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &other) const override { return limit_expr()->fast_equals(*static_cast<const Tail &>(other).limit_expr()); }
    size_t parameter_hash() const override { return limit_expr()->hash_code(); }
private:
    PlanningFields<cppgc::Member<const Expression>> fields_;
};
class Aggregate final : public UnaryNode {
public:
    using AggregateList=std::vector<Named>;
    static bool is_aggregate_buffer_mutable(const PlanSchema &, const AggregateSupportAdapter * = nullptr);
    static bool supports_hash_aggregate(const Attributes &, const Expressions &, const AggregateSupportAdapter * = nullptr);
    static bool supports_object_hash_aggregate(const std::vector<PlanningBorrow<const AggregateExpression>> &,
        const Expressions &, const AggregateSupportAdapter * = nullptr);
private:
    using StoredGroups=std::vector<cppgc::Member<const Expression>>;
    using StoredAggregates=std::vector<cppgc::Member<const NamedExpression>>;
    struct GCArgs {
        PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<StoredGroups,StoredAggregates,cppgc::Member<const AggregateHint>,std::optional<bool>> fields;
    };
    friend struct NodeFactory<Aggregate>;
    static GCArgs prepare(PlanningOwnerAccess &,Expressions,AggregateList,Ptr,PlanningBorrow<const AggregateHint> = {});
public:
    Aggregate(PlanningOwnerAccess &,GCArgs &&) noexcept;
    Expressions grouping_expressions() const { auto access=CurrentAccess::get();return FieldRead<StoredGroups>::read(access,fields_.get<0>()); }
    AggregateList aggregate_expressions() const { auto access=CurrentAccess::get();return FieldRead<StoredAggregates>::read(access,fields_.get<1>()); }
    PlanningBorrow<const AggregateHint> hint() const { auto access=CurrentAccess::get();return access.local(fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor);fields_.Trace(visitor); }
    Attributes output() const override;
    Attributes metadata_output() const override { return {}; }
    bool resolved() const override;
    std::optional<int64_t> max_rows() const override { return fields_.get<0>().empty()?std::optional<int64_t>(1):child()->max_rows(); }
    bool group_only() const;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_aggregate(*this); }
    std::string node_name() const override { return "Aggregate"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::AGGREGATE}; }
    ExpressionSet compute_valid_constraints(const ConstraintOptions &) const override;
private:
    mutable PlanningFields<StoredGroups,StoredAggregates,cppgc::Member<const AggregateHint>,std::optional<bool>> fields_;
};
class Sort final : public UnaryNode {
private:
    using StoredOrder=std::vector<cppgc::Member<const SortOrder>>;
    struct GCArgs { PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredOrder,bool,cppgc::Member<const SortHint>> fields; };
    friend struct NodeFactory<Sort>;
    static GCArgs prepare(PlanningOwnerAccess &,SortOrder::Ordering,bool,Ptr,PlanningBorrow<const SortHint> = {});
public:
    Sort(PlanningOwnerAccess &,GCArgs &&) noexcept;
    SortOrder::Ordering order() const { auto access=CurrentAccess::get();return FieldRead<StoredOrder>::read(access,fields_.get<0>()); }
    bool global() const { return fields_.get<1>(); }
    PlanningBorrow<const SortHint> hint() const { auto access=CurrentAccess::get();return access.local(fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor);fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override { return child()->max_rows(); }
    std::optional<int64_t> max_rows_per_partition() const override { return global() ? max_rows() : child()->max_rows_per_partition(); }
    SortOrder::Ordering output_ordering() const override { return order(); }
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_sort(*this); }
    std::string node_name() const override { return "Sort"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto values=order();return {values.begin(),values.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::SORT}; }
private:
    PlanningFields<StoredOrder,bool,cppgc::Member<const SortHint>> fields_;
};
struct Limit {
    static PlanningBorrow<const UnaryNode> apply(Expression::Ptr,LogicalPlan::Ptr);
    static std::optional<std::pair<Expression::Ptr,LogicalPlan::Ptr>> unapply(const GlobalLimit &);
};
struct OffsetAndLimit {
    static std::optional<std::tuple<int32_t,int32_t,LogicalPlan::Ptr>> unapply(const GlobalLimit &);
};
struct LimitAndOffset {
    static std::optional<std::tuple<int32_t,int32_t,LogicalPlan::Ptr>> unapply(const Offset &);
};
class Sample final : public UnaryNode {
private:
    struct GCArgs { PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<double,double,bool,int64_t> fields; };
    friend struct NodeFactory<Sample>;
    static GCArgs prepare(PlanningOwnerAccess &,double,double,bool,int64_t,Ptr);
public:
    Sample(PlanningOwnerAccess &,GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor);fields_.Trace(visitor); }
    double lower_bound() const { return fields_.get<0>(); }
    double upper_bound() const { return fields_.get<1>(); }
    bool with_replacement() const { return fields_.get<2>(); }
    int64_t seed() const { return fields_.get<3>(); }
    double fraction() const { return fields_.get<1>() - fields_.get<0>(); }
    static constexpr double rounding_epsilon = 1e-6;
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override { return fields_.get<2>() ? std::nullopt : child()->max_rows(); }
    std::optional<int64_t> max_rows_per_partition() const override { return fields_.get<2>() ? std::nullopt : child()->max_rows_per_partition(); }
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_sample(*this); }
    std::string node_name() const override { return "Sample"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(0) + ',' + child()->as_code(); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override {
        auto access=CurrentAccess::get();return NodeFactory<Sample>::make(access,lower_bound(),upper_bound(),with_replacement(),seed(),children.at(0));
    }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<double,double,bool,int64_t> fields_;
};
class Expand final : public UnaryNode {
public:
    using Projections = std::vector<Expressions>;
private:
    using StoredProjections=std::vector<std::vector<cppgc::Member<const Expression>>>;
    using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs { PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredProjections,StoredOutput,std::optional<AttributeSetStored>> fields; };
    friend struct NodeFactory<Expand>;
    static GCArgs prepare(PlanningOwnerAccess &,Projections,Attributes,Ptr);
public:
    Expand(PlanningOwnerAccess &,GCArgs &&) noexcept;
    static PlanningBorrow<const Expand> from_grouping_sets(const std::vector<Attributes> &grouping_sets_attrs,
        const std::vector<PlanningBorrow<const Alias>> &group_by_aliases, const Attributes &group_by_attrs,
        const AttributePtr &grouping_id, const Ptr &child);
    Projections projections() const { auto access=CurrentAccess::get();return FieldRead<StoredProjections>::read(access,fields_.get<0>()); }
    Attributes output() const override { auto access=CurrentAccess::get();return FieldRead<StoredOutput>::read(access,fields_.get<1>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor);fields_.Trace(visitor); }
    Attributes metadata_output() const override { return {}; }
    AttributeSet references() const override;
    AttributeSet produced_attributes() const override;
    std::optional<int64_t> max_rows() const override;
    std::optional<int64_t> max_rows_per_partition() const override;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_expand(*this); }
    std::string node_name() const override { return "Expand"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override { auto access=CurrentAccess::get();return NodeFactory<Expand>::make(access,projections(),output(),children.at(0)); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    ExpressionSet compute_valid_constraints(const ConstraintOptions &) const override { return {}; }
private:
    std::optional<int64_t> multiply_bound(std::optional<int64_t>) const;
    mutable PlanningFields<StoredProjections,StoredOutput,std::optional<AttributeSetStored>> fields_;
};
class Window final : public UnaryNode {
public:
    using WindowExpressions = std::vector<Named>;
private:
    using StoredWindows=std::vector<cppgc::Member<const NamedExpression>>;
    using StoredPartitions=std::vector<cppgc::Member<const Expression>>;
    using StoredOrders=std::vector<cppgc::Member<const SortOrder>>;
    struct GCArgs { PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredWindows,StoredPartitions,StoredOrders,cppgc::Member<const WindowHint>> fields; };
    friend struct NodeFactory<Window>;
    static GCArgs prepare(PlanningOwnerAccess &,WindowExpressions,Expressions,SortOrder::Ordering,Ptr,PlanningBorrow<const WindowHint> = {});
public:
    Window(PlanningOwnerAccess &,GCArgs &&) noexcept;
    WindowExpressions window_expressions() const { auto access=CurrentAccess::get();return FieldRead<StoredWindows>::read(access,fields_.get<0>()); }
    Expressions partition_spec() const { auto access=CurrentAccess::get();return FieldRead<StoredPartitions>::read(access,fields_.get<1>()); }
    SortOrder::Ordering order_spec() const { auto access=CurrentAccess::get();return FieldRead<StoredOrders>::read(access,fields_.get<2>()); }
    PlanningBorrow<const WindowHint> hint() const { auto access=CurrentAccess::get();return access.local(fields_.get<3>()); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor);fields_.Trace(visitor); }
    Attributes output() const override;
    AttributeSet window_output_set() const;
    AttributeSet produced_attributes() const override { return window_output_set(); }
    std::optional<int64_t> max_rows() const override { return child()->max_rows(); }
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_window(*this); }
    std::string node_name() const override { return "Window"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override {
        auto access=CurrentAccess::get();return NodeFactory<Window>::make(access,window_expressions(),partition_spec(),order_spec(),children.at(0),hint());
    }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::WINDOW}; }
private:
    PlanningFields<StoredWindows,StoredPartitions,StoredOrders,cppgc::Member<const WindowHint>> fields_;
};
// basicLogicalOperators.scala:1223-1236. Generic LogicalPlan visitor fallback
// is intentional, matching LogicalPlanVisitor.scala.
class WindowGroupLimit final : public UnaryNode {
private:
    using StoredPartitions=std::vector<cppgc::Member<const Expression>>;
    using StoredOrders=std::vector<cppgc::Member<const SortOrder>>;
    struct GCArgs { PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<StoredPartitions,StoredOrders,cppgc::Member<const Expression>,int32_t> fields; };
    friend struct NodeFactory<WindowGroupLimit>;
    static GCArgs prepare(PlanningOwnerAccess &,Expressions,SortOrder::Ordering,Expression::Ptr,int32_t,Ptr);
public:
    WindowGroupLimit(PlanningOwnerAccess &,GCArgs &&) noexcept;
    Expressions partition_spec() const { auto access=CurrentAccess::get();return FieldRead<StoredPartitions>::read(access,fields_.get<0>()); }
    SortOrder::Ordering order_spec() const { auto access=CurrentAccess::get();return FieldRead<StoredOrders>::read(access,fields_.get<1>()); }
    Expression::Ptr rank_like_function() const { auto access=CurrentAccess::get();return access.local(fields_.get<2>()); }
    int32_t limit() const { return fields_.get<3>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor);fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override { return child()->max_rows(); }
    std::optional<int64_t> max_rows_per_partition() const override { return child()->max_rows_per_partition(); }
    std::string node_name() const override { return "WindowGroupLimit"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override {
        auto access=CurrentAccess::get();return NodeFactory<WindowGroupLimit>::make(access,partition_spec(),order_spec(),rank_like_function(),limit(),children.at(0));
    }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::WINDOW_GROUP_LIMIT}; }
private:
    PlanningFields<StoredPartitions,StoredOrders,cppgc::Member<const Expression>,int32_t> fields_;
};
class Generate final : public UnaryNode {
private:
    using StoredOutput=std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const Generator>,std::vector<int32_t>,bool,std::optional<std::string>,StoredOutput,std::optional<StoredOutput>,std::optional<bool>> fields;
    };
    friend struct NodeFactory<Generate>;
    static GCArgs prepare(PlanningOwnerAccess &,PlanningBorrow<const Generator>,std::vector<int32_t>,bool,std::optional<std::string>,Attributes,Ptr);
public:
    Generate(PlanningOwnerAccess &,GCArgs &&) noexcept;
    PlanningBorrow<const Generator> generator() const { auto access=CurrentAccess::get();return access.local(fields_.get<0>()); }
    const std::vector<int32_t> &unrequired_child_index() const { return fields_.get<1>(); }
    bool outer() const { return fields_.get<2>(); }
    const std::optional<std::string> &qualifier() const { return fields_.get<3>(); }
    Attributes generator_output() const { auto access=CurrentAccess::get();return FieldRead<StoredOutput>::read(access,fields_.get<4>()); }
    Attributes required_child_output() const;
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor);fields_.Trace(visitor); }
    Attributes nullable_output() const;
    Attributes qualified_generator_output() const;
    Attributes output() const override;
    bool resolved() const override;
    AttributeSet produced_attributes() const override;
    void dispatch(LogicalPlanVisitorDispatch &visitor) const override { visitor.visit_generate(*this); }
    std::string node_name() const override { return "Generate"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children children) const override {
        auto access=CurrentAccess::get();return NodeFactory<Generate>::make(access,generator(),unrequired_child_index(),outer(),qualifier(),generator_output(),children.at(0));
    }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::GENERATE}; }
private:
    mutable PlanningFields<cppgc::Member<const Generator>,std::vector<int32_t>,bool,std::optional<std::string>,StoredOutput,std::optional<StoredOutput>,std::optional<bool>> fields_;
};
class CollectMetrics final : public UnaryNode {
public:
    using Metrics = std::vector<Named>;
private:
    using StoredMetrics=std::vector<cppgc::Member<const NamedExpression>>;
    struct GCArgs { PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<std::string,StoredMetrics,int64_t,std::optional<bool>> fields; };
    friend struct NodeFactory<CollectMetrics>;
    static GCArgs prepare(PlanningOwnerAccess &,std::string,Metrics,Ptr,int64_t);
public:
    CollectMetrics(PlanningOwnerAccess &,GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *v) const override { UnaryNode::Trace(v);fields_.Trace(v); }
    const std::string &name() const { return fields_.get<0>(); }
    Metrics metrics() const { auto access=CurrentAccess::get();return FieldRead<StoredMetrics>::read(access,fields_.get<1>()); }
    int64_t dataframe_id() const { return fields_.get<2>(); }
    bool resolved() const override;
    Attributes output() const override { return child()->output(); }
    std::optional<int64_t> max_rows() const override { return child()->max_rows(); }
    std::optional<int64_t> max_rows_per_partition() const override { return child()->max_rows_per_partition(); }
    std::string node_name() const override { return "CollectMetrics"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { const auto values=metrics();return {values.begin(),values.end()}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children c) const override { return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<CollectMetrics>::make(planning_access,name(),metrics(),c.at(0),dataframe_id()); }(); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    Ptr do_canonicalize() const override;
private:
    mutable PlanningFields<std::string,StoredMetrics,int64_t,std::optional<bool>> fields_;
};
class LateralJoin final : public UnaryNode {
public:
private:
    using StoredCondition=std::optional<cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin;UnaryLike<LogicalPlan>::PreparedChildren children;std::tuple<cppgc::Member<const LateralSubquery>,cppgc::Member<const JoinType>,StoredCondition,std::optional<bool>,std::optional<AttributeSeqStored>,std::optional<AttributeSeqStored>> fields; };
    friend struct NodeFactory<LateralJoin>;
    static GCArgs prepare(PlanningOwnerAccess &,Ptr,PlanningBorrow<const LateralSubquery>,JoinType::Ptr,std::optional<ExprPtr>);
public:
    LateralJoin(PlanningOwnerAccess &,GCArgs &&) noexcept;
    void Trace(cppgc::Visitor *v) const override { UnaryNode::Trace(v);fields_.Trace(v); }
    Ptr left() const { return child(); }
    PlanningBorrow<const LateralSubquery> right() const { auto access=CurrentAccess::get();return access.local(fields_.get<0>()); }
    JoinType::Ptr join_type() const { auto access=CurrentAccess::get();return access.local(fields_.get<1>()); }
    std::optional<ExprPtr> condition() const { auto access=CurrentAccess::get();return FieldRead<StoredCondition>::read(access,fields_.get<2>()); }
    Attributes all_attributes() const override;
    Attributes output() const override;
    Named resolve_children(const std::vector<std::string> &, const Resolver &) const override;
    bool children_resolved() const override { return left()->resolved() && right()->resolved(); }
    bool duplicate_resolved() const { return left()->output_set().intersect(right()->plan()->output_set()).empty(); }
    bool resolved() const override;
    AttributeSet produced_attributes() const override;
    std::string node_name() const override { return "LateralJoin"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children c) const override { return [&] { auto planning_access = CurrentAccess::get(); return NodeFactory<LateralJoin>::make(planning_access,c.at(0),right(),join_type(),condition()); }(); }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::LATERAL_JOIN}; }
private:
    mutable PlanningFields<cppgc::Member<const LateralSubquery>,cppgc::Member<const JoinType>,StoredCondition,std::optional<bool>,std::optional<AttributeSeqStored>,std::optional<AttributeSeqStored>> fields_;
};
} // namespace lemo::catalyst
