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
#include "lemo/catalyst/expressions/non_sql_expression.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
namespace lemo::catalyst {
// Source unresolved.scala's zero-based ordinal marker, distinct from SQL's
// one-based UnresolvedOrdinal. The supplied type is descriptive, not a cast.
class GetColumnByOrdinal final : public NonSQLExpression<UnevaluableExpression<LeafExpression>> {
    using Fields = PlanningFields<int32_t, QualifiedNative<duckdb::LogicalType>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<GetColumnByOrdinal>;
    static GCArgs prepare(PlanningOwnerAccess &access, int32_t ordinal, duckdb::LogicalType type) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, {});
        return {std::move(origin), std::move(children), Fields({ordinal, qualify_native(std::move(type))})};
    }
public:
    GetColumnByOrdinal(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NonSQLExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    int32_t ordinal() const { return fields_.get<0>(); }
    bool resolved() const override { return false; }
    duckdb::LogicalType data_type() const override { return fields_.get<1>().get(); }
    bool nullable() const override { throw std::logic_error("unresolved GetColumnByOrdinal.nullable"); }
    std::string node_name() const override { return "GetColumnByOrdinal"; }
    std::string arg_string(int32_t) const override { return std::to_string(ordinal()) + ", " + data_type().ToString(); }
    std::string code_arguments() const override { return std::to_string(ordinal()) + ',' + quote_json(data_type().ToString()); }
    JsonFields json_fields() const override { return {{"ordinal", std::to_string(ordinal())}, {"dataType", quote_json(data_type().ToString())}}; }
    void Trace(cppgc::Visitor *v) const override { NonSQLExpression::Trace(v); fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("GetColumnByOrdinal is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<GetColumnByOrdinal>::make(access, ordinal(), data_type());
    }
    bool same_parameters(const Expression &e) const override {
        const auto &other = static_cast<const GetColumnByOrdinal &>(e);
        return ordinal() == other.ordinal() && data_type().EqualsIncludingCollation(other.data_type());
    }
    size_t parameter_hash() const override { return data_type().Hash() ^ std::hash<int32_t>{}(ordinal()); }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
