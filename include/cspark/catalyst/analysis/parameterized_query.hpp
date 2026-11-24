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
#include "cspark/catalyst/analysis/unresolved_plan.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include <unordered_map>
namespace cspark::catalyst {
class ParameterizedQuery : public UnresolvedUnaryNode {
protected:
    ParameterizedQuery(PlanningOwnerAccess &access, PreparedOrigin &&origin,
            UnaryLike<LogicalPlan>::PreparedChildren &&children) noexcept
        : UnresolvedUnaryNode(access, std::move(origin), std::move(children)) {}
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::PARAMETERIZED_QUERY}; }
};
class NameParameterizedQuery final : public ParameterizedQuery {
private:
    using StoredValues = std::vector<cppgc::Member<const Expression>>;
    using StoredFields = std::tuple<std::vector<std::string>, StoredValues>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        StoredFields fields;
    };
    friend struct NodeFactory<NameParameterizedQuery>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, std::vector<std::string>, Expressions);
public:
    NameParameterizedQuery(PlanningOwnerAccess &, GCArgs &&) noexcept;
    static PlanningBorrow<const NameParameterizedQuery> from_args(PlanningOwnerAccess &, Ptr,
        const std::unordered_map<std::string, Expression::Ptr> &);
    const std::vector<std::string> &arg_names() const { return fields_.get<0>(); }
    Expressions arg_values() const;
    void Trace(cppgc::Visitor *visitor) const { ParameterizedQuery::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "NameParameterizedQuery"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return arg_values(); }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<std::vector<std::string>, StoredValues> fields_;
};
class PosParameterizedQuery final : public ParameterizedQuery {
private:
    using StoredValues = std::vector<cppgc::Member<const Expression>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<StoredValues> fields;
    };
    friend struct NodeFactory<PosParameterizedQuery>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Expressions);
public:
    PosParameterizedQuery(PlanningOwnerAccess &, GCArgs &&) noexcept;
    Expressions args() const;
    void Trace(cppgc::Visitor *visitor) const { ParameterizedQuery::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "PosParameterizedQuery"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Expressions expression_arguments() const override { return args(); }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<StoredValues> fields_;
};
} // namespace cspark::catalyst
