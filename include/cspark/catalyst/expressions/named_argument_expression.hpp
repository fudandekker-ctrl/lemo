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
class NamedArgumentExpression final : public UnevaluableExpression<UnaryExpression> {
private:
    struct GCArgs;
public:
    NamedArgumentExpression(PlanningOwnerAccess &access, GCArgs &&prepared) noexcept
        : UnevaluableExpression(access, std::move(prepared.origin), std::move(prepared.children)), fields_(std::move(prepared.fields)) {
        static_assert(std::is_nothrow_move_constructible_v<Fields>);
    }
    const std::string &key() const { return fields_.get<0>(); }
    Ptr value() const { return child(); }
    duckdb::LogicalType data_type() const override { return value()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return value()->type_annotations(); }
    std::string node_name() const override { return "NamedArgumentExpression"; }
    std::string arg_string(size_t max_fields) const override { return key() + " => " + value()->simple_string(max_fields); }
    std::string code_arguments() const override { return quote_json(key()) + ',' + value()->as_code(); }
    JsonFields json_fields() const override { return {{"key", quote_json(key())}, {"value", value()->to_json()}}; }
protected:
    bool same_parameters(const Expression &e) const override { return key() == static_cast<const NamedArgumentExpression &>(e).key(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(key()); }
    Ptr copy_with_children(Children c) const override { auto access = execution::CurrentAccess::get(); return access.cast<const Expression>(NodeFactory<NamedArgumentExpression>::make(access, key(), c.at(0))); }
private:
    using Fields = PlanningFields<std::string>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; Fields fields; };
    struct Prepared { GCArgs args; };
    friend class NodeFactory<NamedArgumentExpression>;
    static Prepared prepare(PlanningOwnerAccess &access, std::string key, Ptr value) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(value)});
        return {{std::move(origin), std::move(children), Fields(std::make_tuple(std::move(key)))}};
    }
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *visitor) const override { UnevaluableExpression::Trace(visitor); fields_.Trace(visitor); }
};
} // namespace cspark::catalyst
