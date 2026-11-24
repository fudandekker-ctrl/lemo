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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include "cspark/catalyst/expressions/named_expression.hpp"
#include <functional>

namespace cspark::catalyst {
class MultiAlias final : public NamedExpression, public detail::UnevaluableMarker {
public:
private:
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<MultiAlias>;
    static Prepared prepare(PlanningOwnerAccess &, Ptr, std::vector<std::string>);
public:
    MultiAlias(PlanningOwnerAccess &access, GCArgs &&args) noexcept : NamedExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { NamedExpression::Trace(v); fields_.Trace(v); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Ptr child() const { return children()[0]; }
    const auto &names() const { return fields_.get<1>(); }
    bool resolved() const override { return false; }
    const std::string &name() const override { throw std::logic_error("unresolved multi-alias: name"); }
    ExprId expr_id() const override { throw std::logic_error("unresolved multi-alias: exprId"); }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved multi-alias: dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved multi-alias: nullable"); }
    const std::vector<std::string> &qualifier() const override { throw std::logic_error("unresolved multi-alias: qualifier"); }
    AttributePtr to_attribute() const override { throw std::logic_error("unresolved multi-alias: toAttribute"); }
    NamedExpressionPtr new_instance() const override { throw std::logic_error("unresolved multi-alias: newInstance"); }
    std::string node_name() const override { return "MultiAlias"; }
    std::string simple_string(size_t max_fields = 25) const override;
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::MULTI_ALIAS}; }
private:
    const Fields fields_;
};
class UnresolvedAlias final : public NamedExpression, public detail::UnevaluableMarker {
public:
    using AliasFunction = PlanningClosure<std::string(const Expression::Ptr &)>;
    using AliasFunctionPtr = AliasFunction;
private:
    using StoredFunction = FieldCodec<AliasFunctionPtr>::Stored;
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, StoredFunction>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<UnresolvedAlias>;
    static Prepared prepare(PlanningOwnerAccess &, Ptr, AliasFunctionPtr = {});
public:
    UnresolvedAlias(PlanningOwnerAccess &access, GCArgs &&args) noexcept : NamedExpression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { NamedExpression::Trace(v); fields_.Trace(v); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<0>()); }
    Ptr child() const { return children()[0]; }
    AliasFunctionPtr alias_function() const { auto access = execution::CurrentAccess::get(); return FieldRead<StoredFunction>::read(access, fields_.get<1>()); }
    bool resolved() const override { return false; }
    const std::string &name() const override { throw std::logic_error("unresolved alias: name"); }
    ExprId expr_id() const override { throw std::logic_error("unresolved alias: exprId"); }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved alias: dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved alias: nullable"); }
    const std::vector<std::string> &qualifier() const override { throw std::logic_error("unresolved alias: qualifier"); }
    AttributePtr to_attribute() const override { throw std::logic_error("unresolved alias: toAttribute"); }
    NamedExpressionPtr new_instance() const override { throw std::logic_error("unresolved alias: newInstance"); }
    std::string node_name() const override { return "UnresolvedAlias"; }
    std::string simple_string(size_t max_fields = 25) const override { return pretty_name() + '(' + child()->simple_string(max_fields) + ')'; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::UNRESOLVED_ALIAS}; }
private:
    const Fields fields_;
};
} // namespace cspark::catalyst
