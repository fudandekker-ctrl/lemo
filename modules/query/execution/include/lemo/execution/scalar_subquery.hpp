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
// Spark 4.0.1 subquery.scala ScalarSubquery, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Native result-to-literal boundary.
#pragma once
#include "lemo/execution/subquery.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/analysis/planning_native_error.hpp"
#include "lemo/catalyst/expressions/support_query_context.hpp"

namespace lemo::execution {
class ScalarSubqueryTooManyRows final : public std::runtime_error,
        public catalyst::PlanningNativeError<ScalarSubqueryTooManyRows> {
public:
    explicit ScalarSubqueryTooManyRows(const catalyst::Origin &origin,
            const std::shared_ptr<const catalyst::QueryContext> &context = {})
        : std::runtime_error("SCALAR_SUBQUERY_TOO_MANY_ROWS"),
          fragment(context ? context->fragment() :
              (origin.valid_sql_context() ? origin.sql_fragment() : std::u16string{})),
          context_summary(context ? context->summary() : std::u16string{}),
          start_index(origin.start_index), stop_index(origin.stop_index) {}
    const std::string condition = "SCALAR_SUBQUERY_TOO_MANY_ROWS", sql_state = "21000";
    // Copy source diagnostics; no caller-owned shared control blocks survive.
    const std::u16string fragment, context_summary;
    const std::optional<int64_t> start_index, stop_index;
};
// Reading one completed native cell is a backend adaptation. This role must
// never submit execution, wait for a future, choose output or cast the value.
class ScalarSubqueryRuntime : public PlanningHeapObject {
protected:
    explicit ScalarSubqueryRuntime(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    using Ptr = PlanningBorrow<const ScalarSubqueryRuntime>;
    virtual PlanningBorrow<const catalyst::Literal> single_value(CollectedSubqueryResult::Ptr,
        const duckdb::LogicalType &, catalyst::TypeAnnotationsPtr) const = 0;
};
// Only PlanSubqueries can assign a column of a merged global aggregate.
class MergedScalarColumn final {
    friend class PlanSubqueries;
    explicit MergedScalarColumn(size_t column) : column_(column) {}
public:
    size_t index() const { return column_; }
private:
    size_t column_;
};
class MergedScalarRuntime {
public:
    virtual PlanningBorrow<const catalyst::Literal> value_at(CollectedSubqueryResult::Ptr,
        const duckdb::LogicalType &, catalyst::TypeAnnotationsPtr, size_t) const = 0;
protected:
    ~MergedScalarRuntime() = default;
};
class ScalarSubquery final : public catalyst::SupportQueryContextExpression<catalyst::LeafLike<ExecSubqueryExpression>> {
    using Base = catalyst::SupportQueryContextExpression<catalyst::LeafLike<ExecSubqueryExpression>>;
    using Stored = std::tuple<cppgc::Member<const BaseSubqueryExec>, catalyst::ExprId,
        cppgc::Member<const ScalarSubqueryRuntime>, cppgc::Member<const catalyst::Literal>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedQueryContext context; Stored fields;
        std::optional<MergedScalarColumn> column; };
    friend struct catalyst::NodeFactory<ScalarSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanPtr, catalyst::ExprId, ScalarSubqueryRuntime::Ptr = {},
        std::optional<MergedScalarColumn> = {});
public:
    ScalarSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children), std::move(args.context)),
          column_(args.column), fields_(std::move(args.fields)) {}
    PlanPtr plan() const override { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    catalyst::ExprId expr_id() const override { return fields_.get<1>(); }
    bool merged() const { return column_.has_value(); }
    size_t ordinal() const { return column_ ? column_->index() : 0; }
    duckdb::LogicalType data_type() const override { return plan()->output().at(ordinal())->data_type(); }
    catalyst::TypeAnnotationsPtr type_annotations() const override { return plan()->output().at(ordinal())->type_annotations(); }
    bool nullable() const override { return true; }
    std::shared_ptr<const catalyst::QueryContext> init_query_context() const override { return origin().context(); }
    bool updated() const { return bool(fields_.get<3>()); }
    void update_result() const override;
    // Same explicit prepared-expression boundary as InSubqueryExec's InSet.
    // Callers pass the returned literal to the existing native compiler; the
    // compiler does not acquire an execution-library dependency.
    PlanningBorrow<const catalyst::Literal> to_literal() const;
    PlanningBorrow<const catalyst::PlanExpression<BaseSubqueryExec>> with_new_plan(PlanPtr) const override;
    std::string node_name() const override { return "ScalarSubquery"; }
    std::string arg_string(int32_t fields) const override { return plan()->simple_string(fields); }
    std::string code_arguments() const override { return plan()->as_code() + ", " + std::to_string(expr_id().id); }
    JsonFields json_fields() const override { return {{"plan", plan()->to_json()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    bool same_parameters(const catalyst::Expression &) const override;
    size_t parameter_hash() const override;
private:
    const std::optional<MergedScalarColumn> column_;
    ScalarSubqueryRuntime::Ptr runtime() const { return catalyst::CurrentAccess::get().local(fields_.get<2>()); }
    mutable catalyst::PlanningFields<cppgc::Member<const BaseSubqueryExec>, catalyst::ExprId,
        cppgc::Member<const ScalarSubqueryRuntime>, cppgc::Member<const catalyst::Literal>> fields_;
};
} // namespace lemo::execution
namespace lemo::catalyst {
template<> struct NativeQualification<execution::ScalarSubqueryTooManyRows> {
    static execution::ScalarSubqueryTooManyRows prepare(execution::ScalarSubqueryTooManyRows value) { return value; }
    // Final concrete type with copied strings/offsets only, no graph pointers.
    static void validate(const execution::ScalarSubqueryTooManyRows &) {}
};
} // namespace lemo::catalyst
