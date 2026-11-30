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
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/catalog/column_default_value.hpp"
namespace lemo::catalyst {

class DefaultValueExpression final : public UnevaluableExpression<UnaryExpression> {
    using Shape = UnevaluableExpression<UnaryExpression>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<Expression>::PreparedChildren children; PlanningFields<std::string> fields; };
    friend struct NodeFactory<DefaultValueExpression>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr child, std::string original_sql) {
        auto origin = capture_origin();
        auto children = UnaryLike<Expression>::prepare_children(access, Children{std::move(child)});
        return {std::move(origin), std::move(children), PlanningFields<std::string>(std::make_tuple(std::move(original_sql)))};
    }
public:
    DefaultValueExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
    const std::string &original_sql() const { return fields_.get<0>(); }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    ColumnDefaultValue::Ptr to_v2(const std::string &, const std::string &) const {
        throw std::logic_error("Unsupported DefaultValueExpression V2 column default metadata conversion");
    }
    std::string node_name() const override { return "DefaultValueExpression"; }
    std::string arg_string(int32_t) const override { return fields_.get<0>(); }
    std::string code_arguments() const override { return child()->as_code() + ',' + quote_json(fields_.get<0>()); }
    JsonFields json_fields() const override { return {{"originalSQL", quote_json(fields_.get<0>())}, {"child", child()->to_json()}}; }
protected:
    Ptr copy_with_children(Children c) const override { if (c.size() != 1) throw std::invalid_argument("DefaultValueExpression arity"); auto access = execution::CurrentAccess::get(); return NodeFactory<DefaultValueExpression>::make(access, c[0], fields_.get<0>()); }
    bool same_parameters(const Expression &e) const override { return fields_.get<0>() == static_cast<const DefaultValueExpression &>(e).fields_.get<0>(); }
    size_t parameter_hash() const override { return std::hash<std::string>{}(fields_.get<0>()); }
private:
    const PlanningFields<std::string> fields_;
};
} // namespace lemo::catalyst
