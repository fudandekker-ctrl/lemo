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
#include "lemo/execution/alias_aware_output_expression.hpp"
#include "lemo/execution/generate_predicate_helper.hpp"
#include "lemo/execution/query_execution.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
namespace lemo::execution {
class ProjectExec final : public CodegenSupportNode<PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>> {
public:
    using Base = CodegenSupportNode<PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>>;
    using NamedList = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
private:
    using StoredProjects = std::vector<cppgc::Member<const catalyst::NamedExpression>>;
    struct GCArgs { GCBase base; std::tuple<StoredProjects> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<ProjectExec>;
    static Prepared prepare(PlanningOwnerAccess &, NamedList, Ptr, catalyst::AliasProjectionOptions = {});
public:
    ProjectExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    NamedList project_list() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredProjects>::read(access, fields_.get<0>());
    }
    PlanningBorrow<const ProjectExec> with_project_list_and_child(NamedList, Ptr) const;
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override;
    catalyst::AttributeSet used_inputs() const override;
    InputRDDs input_rdds() const override;
    std::string do_consume(Context &, const ExprCodes &, ExprCode) const override;
    std::string verbose_string_with_operator_id(int32_t = 25) const override;
    std::string node_name() const override { return "Project"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    NamedList output_expressions() const override { return project_list(); }
    catalyst::SortOrder::Ordering ordering_expressions() const override { return child()->output_ordering(); }
    Expressions expression_arguments() const override {
        const auto projects = project_list();
        return {projects.begin(), projects.end()};
    }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
    std::string do_produce(Context &) const override;
private:
    catalyst::PlanningFields<StoredProjects> fields_;
};
class FilterExec final : public GeneratePredicateHelperNode<CodegenSupportNode<UnaryExecNode>> {
    using Base = GeneratePredicateHelperNode<CodegenSupportNode<UnaryExecNode>>;
    struct GCArgs {
        GCBase base;
        std::tuple<cppgc::Member<const catalyst::Expression>> fields;
        cppgc::Member<const QueryExecutionSession> session;
    };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<FilterExec>;
    static Prepared prepare(PlanningOwnerAccess &, catalyst::Expression::Ptr, Ptr);
public:
    FilterExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    catalyst::Expression::Ptr condition() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); metrics_.Trace(visitor); }
    Attributes output() const override;
    catalyst::AttributeSet used_inputs() const override { return {}; }
    InputRDDs input_rdds() const override;
    metric::SQLMetricMap metrics() const override;
    std::string do_consume(Context &, const ExprCodes &, ExprCode) const override;
    std::string verbose_string_with_operator_id(int32_t = 25) const override;
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    std::string node_name() const override { return "Filter"; }
    std::string arg_string(int32_t fields) const override { return condition()->simple_string(fields); }
    std::string code_arguments() const override { return condition()->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    QueryExecutionSession::Ptr copy_context_session() const override {
        return catalyst::CurrentAccess::get().local(metrics_.get<0>());
    }
    Expressions expression_arguments() const override { return {condition()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return condition()->hash_code(); }
    PlanningRDD::Ptr do_execute() const override;
    std::string do_produce(Context &) const override;
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::Expression>> fields_;
    mutable catalyst::PlanningFields<cppgc::Member<const QueryExecutionSession>,
        std::optional<catalyst::QualifiedNative<metric::SQLMetricMapLease>>> metrics_;
};
class UnionExec final : public SparkPlan {
    using StoredChildren = std::vector<cppgc::Member<const SparkPlan>>;
    struct GCArgs { PreparedOrigin origin; std::tuple<StoredChildren> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<UnionExec>;
    static Prepared prepare(PlanningOwnerAccess &, Children);
public:
    UnionExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    catalyst::PlanningChildrenView<const SparkPlan> children() const override { return member_view(fields_.get<0>()); }
    void Trace(cppgc::Visitor *visitor) const override { SparkPlan::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override;
    bool supports_columnar() const override;
    bool supports_row_based() const override;
    std::string node_name() const override { return "Union"; }
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override;
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    PlanningRDD::Ptr do_execute() const override;
    PlanningRDD::Ptr do_execute_columnar() const override;
private:
    catalyst::PlanningFields<StoredChildren> fields_;
};
class CoalesceExec final : public UnaryExecNode {
    struct GCArgs { GCBase base; std::tuple<int32_t> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<CoalesceExec>;
    static Prepared prepare(PlanningOwnerAccess &access, int32_t count, Ptr child) {
        return {{prepare_base(access, std::move(child)), {count}}};
    }
public:
    CoalesceExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    int32_t num_partitions() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { UnaryExecNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override;
    std::string node_name() const override { return "Coalesce"; }
    std::string arg_string(int32_t) const override { return std::to_string(num_partitions()); }
    std::string code_arguments() const override { return std::to_string(num_partitions()) + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"numPartitions", std::to_string(num_partitions())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &other) const override { return num_partitions() == static_cast<const CoalesceExec &>(other).num_partitions(); }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(num_partitions()); }
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<int32_t> fields_;
};
} // namespace lemo::execution
