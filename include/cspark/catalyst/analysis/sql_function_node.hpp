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
#include "cspark/catalyst/catalog/planning_native_sql_function.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
namespace cspark::catalyst {
class SQLFunctionNode final : public UnaryNode {
private:
    using NativeFunction = QualifiedNative<PlanningSQLFunctionValue>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<NativeFunction> fields;
    };
    friend struct NodeFactory<SQLFunctionNode>;
    static GCArgs prepare(PlanningOwnerAccess &, std::shared_ptr<const SQLFunction>, Ptr);
    static GCArgs prepare(PlanningOwnerAccess &, PlanningSQLFunctionValue, Ptr);
public:
    SQLFunctionNode(PlanningOwnerAccess &, GCArgs &&) noexcept;
    const std::shared_ptr<const SQLFunction> &function() const { return fields_.get<0>().get().function(); }
    void Trace(cppgc::Visitor *visitor) const { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
    Attributes output() const override { return child()->output(); }
    std::string node_name() const override { return "SQLFunctionNode"; }
    std::string arg_string(size_t) const override { return function()->name().to_string(); }
    std::string code_arguments() const override { return arg_string(0)+","+child()->as_code(); }
    JsonFields json_fields() const override { return {{"function",quote_json(function()->name().to_string())},{"child",child()->to_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &p) const override { return *function()==*static_cast<const SQLFunctionNode &>(p).function(); }
    size_t parameter_hash() const override { return function()->hash_code(); }
private:
    PlanningFields<NativeFunction> fields_;
};
class SQLTableFunction final : public LeafNode {
private:
    using NativeFunction = QualifiedNative<PlanningSQLFunctionValue>;
    using StoredInputs = std::vector<cppgc::Member<const Expression>>;
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<std::string, NativeFunction, StoredInputs, StoredOutput> fields;
    };
    friend struct NodeFactory<SQLTableFunction>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, std::shared_ptr<const SQLFunction>, Expressions, Attributes);
    static GCArgs prepare(PlanningOwnerAccess &, std::string, PlanningSQLFunctionValue, Expressions, Attributes);
public:
    SQLTableFunction(PlanningOwnerAccess &, GCArgs &&) noexcept;
    const std::string &name() const { return fields_.get<0>(); }
    const std::shared_ptr<const SQLFunction> &function() const { return fields_.get<1>().get().function(); }
    Expressions inputs() const;
    Attributes output() const override;
    void Trace(cppgc::Visitor *visitor) const { LeafNode::Trace(visitor); fields_.Trace(visitor); }
    std::string node_name() const override { return "SQLTableFunction"; }
    std::string arg_string(size_t) const override { return name(); }
    std::string code_arguments() const override { return quote_json(name()); }
    JsonFields json_fields() const override { return {{"name",quote_json(name())}}; }
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::SQL_TABLE_FUNCTION}; }
private:
    PlanningFields<std::string, NativeFunction, StoredInputs, StoredOutput> fields_;
};
} // namespace cspark::catalyst
