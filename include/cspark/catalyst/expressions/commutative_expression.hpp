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
#include "cspark/catalyst/expressions/planning_native_values.hpp"
#include "cspark/catalyst/expressions/unevaluable.hpp"
#include "cspark/catalyst/expressions/expression.hpp"
#include "cspark/catalyst/expressions/eval_mode.hpp"
#include <typeindex>

namespace cspark::catalyst {
struct CommutativeOptions { int32_t multi_commutative_op_threshold = 3; };
// Exact closed settings value: one native integer, no callable or graph field.
template<> struct PlanningFieldTraits<CommutativeOptions> {
    static constexpr bool allowed = true, graph_free = true;
    static void trace(cppgc::Visitor *, const CommutativeOptions &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const CommutativeOptions &) noexcept {}
};
class CommutativeExpression {
public:
    virtual ~CommutativeExpression() = default;
    using Collector = std::function<std::optional<Expression::Children>(const Expression &)>;
    using Builder = std::function<Expression::Ptr(Expression::Ptr,Expression::Ptr)>;
    static Expression::Children gather_commutative(const Expression::Ptr &,const Collector &);
protected:
    static Expression::Children order_commutative(const Expression &, const Collector &);
    static Expression::Ptr build_canonicalized_plan(const Expression &,const Collector &,const Builder &,
        CommutativeOptions,std::optional<EvalMode> = {});
};
// std::type_index is a value holding only a const std::type_info identity.
// It has no expression, heap, callback, or owner lease attachment.
template<> struct NativeQualification<std::type_index> {
    static std::type_index prepare(std::type_index value) { validate(value); return value; }
    static void validate(const std::type_index &) {}
};
class MultiCommutativeOp final : public Expression, public detail::UnevaluableMarker {
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, QualifiedNative<std::type_index>,
        std::optional<EvalMode>, cppgc::Member<const Expression>>;
    struct GCArgs {
        PreparedOrigin origin;
        Fields fields;
        GCArgs(PreparedOrigin &&origin, Fields &&fields) noexcept
            : origin(std::move(origin)), fields(std::move(fields)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; Children pins; };
    friend struct NodeFactory<MultiCommutativeOp>;
    static Prepared prepare(execution::PlanningOwnerAccess &, Children, std::type_index, std::optional<EvalMode>, Ptr);
public:
    MultiCommutativeOp(execution::PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningChildrenView<const Expression> children() const override;
    std::type_index op_class() const { return fields_.get<1>().get(); }
    const std::optional<EvalMode> &eval_mode() const { return fields_.get<2>(); }
    Ptr original_root() const {
        auto access = execution::CurrentAccess::get(); return access.local(fields_.get<3>()); }
    void Trace(cppgc::Visitor *v) const override { Expression::Trace(v); fields_.Trace(v); }
    bool nullable() const override;
    duckdb::LogicalType data_type() const override;
    std::string node_name() const override { return "MultiCommutativeOp"; }
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
private:
    const Fields fields_;
};
} // namespace cspark::catalyst
