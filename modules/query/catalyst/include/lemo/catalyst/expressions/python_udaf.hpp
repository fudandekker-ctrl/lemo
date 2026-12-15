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
// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/expressions/native_scalar_udf.hpp"
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include "lemo/catalyst/expressions/non_sql_expression.hpp"
namespace lemo::catalyst {
// Source is an AggregateFunction, not the Unevaluable trait. Native planning
// exposes no row eval/JVM codegen API; execution adapters must reject this family.
class UnevaluableAggregateFunc : public AggregateFunction {
public:
    duckdb::LogicalType agg_buffer_schema() const override;
    BufferAttributes agg_buffer_attributes() const override;
    BufferAttributes input_agg_buffer_attributes() const override;
protected:
    using AggregateFunction::AggregateFunction;
};
class PythonUDAF final : public NonSQLExpression<UnevaluableAggregateFunc>, public NativeFunctionExpression {
    using Shape = NonSQLExpression<UnevaluableAggregateFunc>;
    using Fields = PlanningFields<std::string, cppgc::Member<const NativeFunctionDefinition>,
        QualifiedNative<AnnotatedType>, std::vector<cppgc::Member<const Expression>>, bool, ExprId>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<PythonUDAF>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, PlanningBorrow<const NativeFunctionDefinition>,
        AnnotatedType, Children, bool, ExprId = ExprId::new_expr_id());
public:
    PythonUDAF(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    const std::string &name() const override { return fields_.get<0>(); }
    PlanningBorrow<const NativeFunctionDefinition> function() const override { return CurrentAccess::get().local(fields_.get<1>()); }
    const AnnotatedType &result_type() const { return fields_.get<2>().get(); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<3>()); }
    bool udf_deterministic() const override { return fields_.get<4>(); }
    ExprId result_id() const override { return fields_.get<5>(); }
    int32_t eval_type() const { return 202; }
    duckdb::LogicalType data_type() const override { return result_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return result_type().annotations; }
    bool nullable() const override { return true; }
    bool deterministic() const override;
    using Shape::sql;
    std::string sql(bool is_distinct) const override;
    std::string to_agg_string(bool is_distinct) const override;
    std::string node_name() const override { return "PythonUDAF"; }
    std::string simple_string(int32_t = 25) const override;
    std::string arg_string(int32_t) const override { return name(); }
    std::string code_arguments() const override { return simple_string(); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::PYTHON_UDF}; }
private:
    const Fields fields_;
};
// Source diagnostic placeholder: three fields, no callable or execution role.
class PrettyPythonUDF final : public NonSQLExpression<UnevaluableAggregateFunc> {
    using Shape = NonSQLExpression<UnevaluableAggregateFunc>;
    using Fields = PlanningFields<std::string, QualifiedNative<AnnotatedType>, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<PrettyPythonUDF>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, AnnotatedType, Children);
public:
    PrettyPythonUDF(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    const std::string &name() const { return fields_.get<0>(); }
    const AnnotatedType &result_type() const { return fields_.get<1>().get(); }
    duckdb::LogicalType data_type() const override { return result_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return result_type().annotations; }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<2>()); }
    bool nullable() const override { return true; }
    using Shape::sql;
    std::string sql(bool is_distinct) const override;
    std::string to_agg_string(bool is_distinct) const override;
    std::string simple_string(int32_t = 25) const override;
    std::string node_name() const override { return "PrettyPythonUDF"; }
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
