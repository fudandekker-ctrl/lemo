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
#include "lemo/catalyst/expressions/named_expression.hpp"
#include "lemo/catalyst/expressions/attribute_set.hpp"
#include "lemo/catalyst/expressions/literal.hpp"

namespace lemo::catalyst {
enum class AggregateMode { Partial, PartialMerge, Final, Complete };
class AggregateExpression;
// State/schema identities only. Native implementations supply metadata for
// DuckDB-owned state; no row buffers or update/merge/eval routines live here.
class AggregateFunction : public Expression {
public:
    using BufferAttributes=std::vector<PlanningBorrow<const AttributeReference>>;
    bool foldable() const final { return false; }
    virtual duckdb::LogicalType agg_buffer_schema() const = 0;
    virtual BufferAttributes agg_buffer_attributes() const = 0;
    virtual BufferAttributes input_agg_buffer_attributes() const = 0;
    virtual PlanningBorrow<const Literal> default_result() const { return {}; }
    PlanningBorrow<const Literal> checked_default_result() const;
    // Native semantic evidence; unknown functions retain DISTINCT.
    virtual bool duplicate_agnostic() const { return false; }
    // Qualified EliminateSorts fact; unknown aggregate families retain ordering.
    virtual bool sort_order_irrelevant() const { return false; }
    // A hard input bound may prove native accumulation safe in any order.
    virtual bool sort_order_irrelevant(std::optional<int64_t>) const { return sort_order_irrelevant(); }
    PlanningBorrow<const AggregateExpression> to_aggregate_expression(bool is_distinct=false,std::optional<Ptr> filter={}) const;
    using Expression::sql;
    virtual std::string sql(bool is_distinct) const;
    virtual std::string to_agg_string(bool is_distinct) const;
protected:
    AggregateFunction(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept : Expression(access, std::move(origin)) {}
};
class AggregateExpression final : public Expression, public detail::UnevaluableMarker {
    using Fields = PlanningFields<cppgc::Member<const AggregateFunction>, AggregateMode, bool,
        std::optional<cppgc::Member<const Expression>>, ExprId, std::vector<cppgc::Member<const Expression>>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<AggregateExpression>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const AggregateFunction>, AggregateMode, bool,
        std::optional<Ptr> = {}, ExprId = ExprId::new_expr_id());
public:
    AggregateExpression(PlanningOwnerAccess &, GCArgs &&) noexcept;
    PlanningBorrow<const AggregateFunction> aggregate_function() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    AggregateMode mode() const { return fields_.get<1>(); }
    bool is_distinct() const { return fields_.get<2>(); }
    std::optional<Ptr> filter() const { auto access = execution::CurrentAccess::get(); return FieldRead<std::optional<cppgc::Member<const Expression>>>::read(access, fields_.get<3>()); }
    ExprId result_id() const { return fields_.get<4>(); }
    AttributePtr result_attribute() const;
    AttributeSet filter_attributes() const;
    AttributeSet references() const override;
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<5>()); }
    duckdb::LogicalType data_type() const override { return aggregate_function()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return aggregate_function()->type_annotations(); }
    bool nullable() const override { return aggregate_function()->nullable(); }
    static bool contains_aggregate(const Expression &);
    void Trace(cppgc::Visitor *visitor) const override { Expression::Trace(visitor); fields_.Trace(visitor); cache_.Trace(visitor); }
    std::string node_name() const override { return "AggregateExpression"; }
    std::string sql() const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    Ptr compute_canonicalized() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::AGGREGATE_EXPRESSION}; }
private:
    const Fields fields_;
    mutable std::once_flag result_once_, references_once_;
    mutable PlanningFields<cppgc::Member<const Attribute>, std::optional<AttributeSetStored>> cache_ {
        std::tuple<cppgc::Member<const Attribute>, std::optional<AttributeSetStored>>{}};
};
} // namespace lemo::catalyst
