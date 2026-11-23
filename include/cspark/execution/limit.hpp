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
#include "cspark/execution/alias_aware_output_expression.hpp"
namespace cspark::execution {
class LimitExec : public UnaryExecNode {
public:
    virtual int32_t limit() const = 0;
protected:
    explicit LimitExec(Ptr child) : UnaryExecNode(std::move(child)) {}
};
// limit.scala:192-301. DuckDB replaces JVM codegen and iterator computation.
class BaseLimitExec : public LimitExec {
public:
    int32_t limit() const final { return limit_; }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    catalyst::AttributeSet used_inputs() const { return {}; }
    std::string arg_string(size_t) const override { return std::to_string(limit_); }
    std::string code_arguments() const override { return std::to_string(limit_) + "," + child()->as_code(); }
    JsonFields json_fields() const override { return {{"limit", std::to_string(limit_)}}; }
protected:
    BaseLimitExec(int32_t limit, Ptr child) : LimitExec(std::move(child)), limit_(limit) {}
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return std::hash<int32_t>{}(limit_); }
    BatchRDDPtr do_execute() const override;
private:
    const int32_t limit_;
};
class LocalLimitExec final : public BaseLimitExec {
public:
    LocalLimitExec(int32_t limit, Ptr child) : BaseLimitExec(limit, std::move(child)) {}
    std::string node_name() const override { return "LocalLimit"; }
protected:
    Ptr copy_with_children(Children) const override;
};
class GlobalLimitExec final : public BaseLimitExec {
public:
    GlobalLimitExec(int32_t limit, Ptr child, int32_t offset = 0);
    int32_t offset() const { return offset_; }
    std::vector<std::shared_ptr<const catalyst::Distribution>> required_child_distribution() const override;
    std::string node_name() const override { return "GlobalLimit"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
private:
    const int32_t offset_;
};
// Collection nodes retain source Unspecified child distribution: their
// distributed candidate/merge execution belongs to the RDD/Task adapter.
class CollectLimitExec final : public LimitExec {
public:
    CollectLimitExec(int32_t limit, Ptr child, int32_t offset = 0);
    int32_t limit() const override { return limit_; }
    int32_t offset() const { return offset_; }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return catalyst::SinglePartition::instance(); }
    std::string node_name() const override { return "CollectLimit"; }
    std::string arg_string(size_t) const override { return std::to_string(limit_) + ", " + std::to_string(offset_); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    BatchRDDPtr do_execute() const override;
private:
    const int32_t limit_, offset_;
};
class CollectTailExec final : public LimitExec {
public:
    CollectTailExec(int32_t limit, Ptr child);
    int32_t limit() const override { return limit_; }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return catalyst::SinglePartition::instance(); }
    std::string node_name() const override { return "CollectTail"; }
    std::string arg_string(size_t) const override { return std::to_string(limit_); }
    std::string code_arguments() const override { return std::to_string(limit_) + "," + child()->as_code(); }
    JsonFields json_fields() const override { return {{"limit", std::to_string(limit_)}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return std::hash<int32_t>{}(limit_); }
    BatchRDDPtr do_execute() const override;
private:
    const int32_t limit_;
};
class TakeOrderedAndProjectExec final : public OrderPreservingUnaryExecNode {
public:
    using NamedList = std::vector<std::shared_ptr<const catalyst::NamedExpression>>;
    TakeOrderedAndProjectExec(int32_t limit, catalyst::SortOrder::Ordering, NamedList, Ptr child,
        int32_t offset = 0, catalyst::AliasProjectionOptions = {});
    int32_t limit() const { return limit_; }
    int32_t offset() const { return offset_; }
    const catalyst::SortOrder::Ordering &sort_order() const { return order_; }
    const NamedList &project_list() const { return projects_; }
    Attributes output() const override;
    catalyst::PartitioningPtr output_partitioning() const override { return catalyst::SinglePartition::instance(); }
    std::string node_name() const override { return "TakeOrderedAndProject"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    NamedList output_expressions() const override { return projects_; }
    catalyst::SortOrder::Ordering ordering_expressions() const override { return order_; }
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    BatchRDDPtr do_execute() const override;
private:
    const int32_t limit_, offset_;
    const catalyst::SortOrder::Ordering order_;
    const NamedList projects_;
};
} // namespace cspark::execution
