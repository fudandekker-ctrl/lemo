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
#include "cspark/execution/alias_aware_output_expression.hpp"
#include "cspark/catalyst/expressions/boolean_expressions.hpp"
namespace cspark::execution {
class ProjectExec final : public PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode> {
public:
    using Base=PartitioningPreservingUnaryExecNode<OrderPreservingUnaryExecNode>;
    using NamedList=std::vector<std::shared_ptr<const catalyst::NamedExpression>>;
    ProjectExec(NamedList,Ptr child,catalyst::AliasProjectionOptions = {});
    const NamedList &project_list() const { return projects_; }
    std::shared_ptr<const ProjectExec> with_project_list_and_child(NamedList, Ptr) const;
    Attributes output() const override;
    catalyst::AttributeSet used_inputs() const;
    std::string node_name() const override { return "Project"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
protected:
    NamedList output_expressions() const override { return projects_; }
    catalyst::SortOrder::Ordering ordering_expressions() const override { return child()->output_ordering(); }
    Expressions expression_arguments() const override { return {projects_.begin(),projects_.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    BatchRDDPtr do_execute() const override;
private:
    const NamedList projects_;
};
class FilterExec final : public UnaryExecNode {
public:
    FilterExec(catalyst::Expression::Ptr condition,Ptr child);
    const catalyst::Expression::Ptr &condition() const { return condition_; }
    Attributes output() const override;
    catalyst::AttributeSet used_inputs() const { return {}; }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    std::string node_name() const override { return "Filter"; }
    std::string arg_string(size_t fields) const override { return condition_->simple_string(fields); }
    std::string code_arguments() const override { return condition_->as_code(); }
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {condition_}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return condition_->hash_code(); }
    BatchRDDPtr do_execute() const override;
private:
    const catalyst::Expression::Ptr condition_;
};
// basicPhysicalOperators.scala:686-715. A multi-child plan, not a Gather.
class UnionExec final : public SparkPlan {
public:
    explicit UnionExec(Children children);
    const Children &children() const override { return children_; }
    Attributes output() const override;
    bool supports_columnar() const override;
    bool supports_row_based() const override;
    std::string node_name() const override { return "Union"; }
    std::string arg_string(size_t) const override { return {}; }
    std::string code_arguments() const override;
    JsonFields json_fields() const override { return {}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    BatchRDDPtr do_execute() const override;
    BatchRDDPtr do_execute_columnar() const override;
private:
    const Children children_;
};
// basicPhysicalOperators.scala:731-768. Explicit narrow coalesce; no child Gather.
class CoalesceExec final : public UnaryExecNode {
public:
    CoalesceExec(int32_t num_partitions, Ptr child) : UnaryExecNode(std::move(child)), count_(num_partitions) {}
    int32_t num_partitions() const { return count_; }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override;
    std::string node_name() const override { return "Coalesce"; }
    std::string arg_string(size_t) const override { return std::to_string(count_); }
    std::string code_arguments() const override { return std::to_string(count_) + ',' + child()->as_code(); }
    JsonFields json_fields() const override { return {{"numPartitions", std::to_string(count_)}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &other) const override { return count_ == static_cast<const CoalesceExec &>(other).count_; }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(count_); }
    BatchRDDPtr do_execute() const override;
private:
    const int32_t count_;
};
} // namespace cspark::execution
