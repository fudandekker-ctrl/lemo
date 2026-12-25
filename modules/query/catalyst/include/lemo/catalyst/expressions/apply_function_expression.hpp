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
#include "lemo/catalyst/expressions/expression.hpp"
#include "lemo/catalyst/expressions/native_callable.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
#include "lemo/catalyst/expressions/expects_input_types.hpp"
namespace lemo::catalyst {
// Source ScalarFunction metadata is supplied by the native backend; there is
// no reused InternalRow, produceResult, JVM CodegenFallback or C++ eval kernel.
class ApplyFunctionExpression final : public Expression, public UserDefinedExpression, public ImplicitCastInputTypes {
    using Fields = PlanningFields<cppgc::Member<const NativeScalarFunction>, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    struct Prepared { GCArgs args; };
    friend struct NodeFactory<ApplyFunctionExpression>;
    static Prepared prepare(PlanningOwnerAccess &, execution::PlanningBorrow<const NativeScalarFunction>, Children);
public:
    ApplyFunctionExpression(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Expression(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<1>()); }
    execution::PlanningBorrow<const NativeScalarFunction> function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    const std::string &name() const override { return function()->debug_name(); }
    duckdb::LogicalType data_type() const override { return function()->result_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return function()->result_type().annotations; }
    bool nullable() const override { return function()->result_nullable(); }
    bool null_intolerant() const override { return function()->propagates_null_arguments() && resolved(); }
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override { return function()->throwable() || Expression::throwable(); }
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "ApplyFunctionExpression"; }
    std::string arg_string(int32_t) const override { return name(); }
    std::string code_arguments() const override { return name(); }
    JsonFields json_fields() const override { return {{"function",quote_json(name())}}; }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function()->hash_code(); }
private:
    const Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { Expression::Trace(v); fields_.Trace(v); }
};
} // namespace lemo::catalyst
