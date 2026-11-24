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
#include "cspark/catalyst/expressions/unevaluable.hpp"
namespace cspark::catalyst {
class Parameter : public UnevaluableExpression<LeafExpression> {
public:
    virtual std::string name() const = 0;
    bool resolved() const final { return false; }
    duckdb::LogicalType data_type() const final { throw std::logic_error("unbound parameter dataType: " + name()); }
    bool nullable() const final { throw std::logic_error("unbound parameter nullable: " + name()); }
protected:
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::PARAMETER}; }
private:
    Parameter(PlanningOwnerAccess &access, PreparedOrigin &&origin, LeafLike<Expression>::PreparedChildren &&children) noexcept : UnevaluableExpression(access, std::move(origin), std::move(children)) {}
    friend class NamedParameter;
    friend class PosParameter;
};
class NamedParameter final : public Parameter {
private:
    using Fields = PlanningFields<std::string>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<NamedParameter>;
    static Prepared prepare(PlanningOwnerAccess &access, std::string value) { auto origin = capture_origin(); auto children = LeafLike<Expression>::prepare_children(access, Children{}); return {{std::move(origin), std::move(children), Fields(std::make_tuple(std::move(value)))}}; }
public:
    NamedParameter(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Parameter(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Parameter::Trace(v); fields_.Trace(v); }
    std::string name() const override { return fields_.get<0>(); }
    std::string node_name() const override { return "NamedParameter"; }
    std::string arg_string(size_t) const override { return fields_.get<0>(); }
    std::string code_arguments() const override { return quote_json(fields_.get<0>()); }
    JsonFields json_fields() const override { return {{"name", quote_json(fields_.get<0>())}}; }
protected:
    Ptr copy_with_children(Children children) const override;
    bool same_parameters(const Expression &e) const override { return fields_.get<0>() == static_cast<const NamedParameter &>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(fields_.get<0>()); }
private:
    const Fields fields_;
};
class PosParameter final : public Parameter {
private:
    using Fields = PlanningFields<int32_t>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<PosParameter>;
    static Prepared prepare(PlanningOwnerAccess &access, int32_t value) { auto origin = capture_origin(); auto children = LeafLike<Expression>::prepare_children(access, Children{}); return {{std::move(origin), std::move(children), Fields(std::make_tuple(std::move(value)))}}; }
public:
    PosParameter(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Parameter(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Parameter::Trace(v); fields_.Trace(v); }
    int32_t pos() const { return fields_.get<0>(); }
    std::string name() const override { return "_" + std::to_string(fields_.get<0>()); }
    std::string node_name() const override { return "PosParameter"; }
    std::string arg_string(size_t) const override { return std::to_string(fields_.get<0>()); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"pos", std::to_string(fields_.get<0>())}}; }
protected:
    Ptr copy_with_children(Children children) const override;
    bool same_parameters(const Expression &e) const override { return fields_.get<0>() == static_cast<const PosParameter &>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return std::hash<int32_t>{}(fields_.get<0>()); }
private:
    const Fields fields_;
};
} // namespace cspark::catalyst
