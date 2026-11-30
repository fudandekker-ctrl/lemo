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
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/alias_aware_output_expression.hpp"
namespace lemo::execution {
class LimitExec : public UnaryExecNode {
public:
    virtual int32_t limit() const = 0;
protected:
    LimitExec(PlanningOwnerAccess &access, GCBase &&base) noexcept
        : UnaryExecNode(access, std::move(base)) {}
};
class BaseLimitExec : public LimitExec {
public:
    int32_t limit() const final { return limit_fields_.get<0>(); }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return child()->output_partitioning(); }
    catalyst::SortOrder::Ordering output_ordering() const override { return child()->output_ordering(); }
    catalyst::AttributeSet used_inputs() const { return {}; }
    std::string arg_string(int32_t) const override { return std::to_string(limit()); }
    std::string code_arguments() const override { return std::to_string(limit()) + "," + child()->as_code(); }
    JsonFields json_fields() const override { return {{"limit", std::to_string(limit())}}; }
    void Trace(cppgc::Visitor *visitor) const override { LimitExec::Trace(visitor); limit_fields_.Trace(visitor); }
protected:
    using LimitGCBase = std::pair<GCBase, int32_t>;
    static LimitGCBase prepare_limit(PlanningOwnerAccess &access, int32_t limit, Ptr child) {
        return {prepare_base(access, std::move(child)), limit};
    }
    BaseLimitExec(PlanningOwnerAccess &access, LimitGCBase &&base) noexcept
        : LimitExec(access, std::move(base.first)), limit_fields_(std::make_tuple(base.second)) {}
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return std::hash<int32_t>{}(limit()); }
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<int32_t> limit_fields_;
};
class LocalLimitExec final : public BaseLimitExec {
    struct GCArgs { LimitGCBase base; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<LocalLimitExec>;
    static Prepared prepare(PlanningOwnerAccess &access, int32_t limit, Ptr child) {
        return {{prepare_limit(access, limit, std::move(child))}};
    }
public:
    LocalLimitExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BaseLimitExec(access, std::move(args.base)) {}
    std::string node_name() const override { return "LocalLimit"; }
protected:
    Ptr copy_with_children(Children) const override;
};
class GlobalLimitExec final : public BaseLimitExec {
    struct GCArgs { LimitGCBase base; std::tuple<int32_t> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<GlobalLimitExec>;
    static Prepared prepare(PlanningOwnerAccess &, int32_t, Ptr, int32_t = 0);
public:
    GlobalLimitExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    int32_t offset() const { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { BaseLimitExec::Trace(visitor); fields_.Trace(visitor); }
    std::vector<PlanningBorrow<const catalyst::Distribution>> required_child_distribution() const override;
    std::string node_name() const override { return "GlobalLimit"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
private:
    catalyst::PlanningFields<int32_t> fields_;
};
class CollectLimitExec final : public LimitExec {
    struct GCArgs { GCBase base; std::tuple<int32_t, int32_t> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<CollectLimitExec>;
    static Prepared prepare(PlanningOwnerAccess &, int32_t, Ptr, int32_t = 0);
public:
    CollectLimitExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    int32_t limit() const override { return fields_.get<0>(); }
    int32_t offset() const { return fields_.get<1>(); }
    void Trace(cppgc::Visitor *visitor) const override { LimitExec::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return catalyst::SinglePartition::instance(); }
    std::string node_name() const override { return "CollectLimit"; }
    std::string arg_string(int32_t) const override { return std::to_string(limit()) + ", " + std::to_string(offset()); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<int32_t, int32_t> fields_;
};
class CollectTailExec final : public LimitExec {
    struct GCArgs { GCBase base; std::tuple<int32_t> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<CollectTailExec>;
    static Prepared prepare(PlanningOwnerAccess &, int32_t, Ptr);
public:
    CollectTailExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    int32_t limit() const override { return fields_.get<0>(); }
    void Trace(cppgc::Visitor *visitor) const override { LimitExec::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    catalyst::PartitioningPtr output_partitioning() const override { return catalyst::SinglePartition::instance(); }
    std::string node_name() const override { return "CollectTail"; }
    std::string arg_string(int32_t) const override { return std::to_string(limit()); }
    std::string code_arguments() const override { return std::to_string(limit()) + "," + child()->as_code(); }
    JsonFields json_fields() const override { return {{"limit", std::to_string(limit())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override { return std::hash<int32_t>{}(limit()); }
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<int32_t> fields_;
};
class TakeOrderedAndProjectExec final : public OrderPreservingUnaryExecNode {
    using StoredOrder = std::vector<cppgc::Member<const catalyst::SortOrder>>;
    using StoredProjects = std::vector<cppgc::Member<const catalyst::NamedExpression>>;
    using Stored = std::tuple<int32_t, int32_t, StoredOrder, StoredProjects>;
    struct GCArgs { GCBase base; Stored fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<TakeOrderedAndProjectExec>;
public:
    using NamedList = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
private:
    static Prepared prepare(PlanningOwnerAccess &, int32_t, catalyst::SortOrder::Ordering, NamedList, Ptr,
        int32_t = 0, catalyst::AliasProjectionOptions = {});
public:
    TakeOrderedAndProjectExec(PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningBorrow<const TakeOrderedAndProjectExec> with_sort_order_and_child(catalyst::SortOrder::Ordering, Ptr) const;
    int32_t limit() const { return std::get<0>(fields_.get<0>()); }
    int32_t offset() const { return std::get<1>(fields_.get<0>()); }
    catalyst::SortOrder::Ordering sort_order() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredOrder>::read(access, std::get<2>(fields_.get<0>()));
    }
    NamedList project_list() const {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredProjects>::read(access, std::get<3>(fields_.get<0>()));
    }
    Attributes output() const override;
    catalyst::PartitioningPtr output_partitioning() const override { return catalyst::SinglePartition::instance(); }
    std::string node_name() const override { return "TakeOrderedAndProject"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *v) const override { OrderPreservingUnaryExecNode::Trace(v); fields_.Trace(v); }
protected:
    NamedList output_expressions() const override { return project_list(); }
    catalyst::SortOrder::Ordering ordering_expressions() const override { return sort_order(); }
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
private:
    catalyst::PlanningFields<Stored> fields_;
};
} // namespace lemo::execution
