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
#include "cspark/catalyst/expressions/list_query.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/sort_order.hpp"
namespace cspark::catalyst {
struct NativeInSubqueryBinding {
    std::vector<duckdb::LogicalType> value_types, query_types;
    std::optional<NativeNamedStructBinding> row;
    NativeOrderingBinding ordering;
};
class InSubquery final : public UnevaluableExpression<Predicate<Expression>> {
    using StoredRow = std::tuple<std::vector<cppgc::Member<const Expression>>, std::vector<std::optional<std::string>>,
        std::vector<QualifiedNative<duckdb::LogicalType>>, std::optional<QualifiedNative<duckdb::LogicalType>>>;
    using StoredBinding = std::tuple<QualifiedNative<std::vector<duckdb::LogicalType>>, QualifiedNative<std::vector<duckdb::LogicalType>>,
        std::optional<StoredRow>, QualifiedNative<NativeOrderingBinding>>;
    using Fields = PlanningFields<std::vector<cppgc::Member<const Expression>>, cppgc::Member<const ListQuery>, bool,
        std::optional<StoredBinding>, std::vector<cppgc::Member<const Expression>>, cppgc::Member<const Expression>>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct NodeFactory<InSubquery>;
    static GCArgs prepare(PlanningOwnerAccess &, Children, execution::PlanningBorrow<const ListQuery>, bool = false,
        std::optional<NativeInSubqueryBinding> = {});
public:
    InSubquery(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression<Predicate<Expression>>(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    PlanningChildrenView<const Expression> values() const { return member_view(fields_.get<0>()); }
    execution::PlanningBorrow<const ListQuery> query() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    PlanningChildrenView<const Expression> children() const override { return member_view(fields_.get<4>()); }
    bool legacy_in_subquery_nullability() const { return fields_.get<2>(); }
    std::optional<NativeInSubqueryBinding> native_binding() const;
    Ptr value() const;
    bool nullable() const override;
    TypeCheckResult check_input_data_types() const override;
    bool binding_matches_input() const;
    execution::PlanningBorrow<const InSubquery> with_native_binding(NativeInSubqueryBinding) const;
    std::string node_name() const override { return "InSubquery"; }
    std::string sql() const override;
    std::string arg_string(size_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::IN_SUBQUERY}; }
private:
    mutable std::once_flag value_once_;
    mutable Fields fields_;
public:
    void Trace(cppgc::Visitor *v) const override { UnevaluableExpression<Predicate<Expression>>::Trace(v); fields_.Trace(v); }

};
} // namespace cspark::catalyst
