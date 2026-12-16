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
// Display adaptation of Spark 4.0.1 PrettyPythonUDF, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; aggregate inheritance is not needed for rendering.
#pragma once
#include "lemo/catalyst/expressions/non_sql_expression.hpp"
#include "lemo/catalyst/expressions/unevaluable.hpp"
namespace lemo::catalyst {
// Function display only: no callable, aggregate role or execution capability.
class PrettyFunctionExpression final : public NonSQLExpression<Unevaluable> {
    using Shape = NonSQLExpression<Unevaluable>;
    using Fields = PlanningFields<std::string, QualifiedNative<AnnotatedType>, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<PrettyFunctionExpression>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, AnnotatedType, Children);
public:
    PrettyFunctionExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    const std::string &name() const { return fields_.get<0>(); }
    const AnnotatedType &result_type() const { return fields_.get<1>().get(); }
    duckdb::LogicalType data_type() const override { return result_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return result_type().annotations; }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<2>()); }
    bool nullable() const override { return true; }
    std::string simple_string(int32_t = 25) const override;
    std::string node_name() const override { return "PrettyFunctionExpression"; }
    std::string arg_string(int32_t) const override { return name(); }
    std::string code_arguments() const override { return simple_string(); }
    JsonFields json_fields() const override { return {{"name", quote_json(name())}}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
