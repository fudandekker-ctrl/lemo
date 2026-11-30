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
namespace lemo::catalyst {
class GetViewColumnByNameAndOrdinal final : public NonSQLExpression<UnevaluableExpression<LeafExpression>> {
    using Fields = PlanningFields<std::string, std::string, int32_t, int32_t, std::optional<std::string>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<GetViewColumnByNameAndOrdinal>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string view, std::string column, int32_t ordinal,
            int32_t expected, std::optional<std::string> ddl = {}) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, {});
        return {std::move(origin), std::move(children), Fields({std::move(view), std::move(column), ordinal, expected, std::move(ddl)})};
    }
public:
    GetViewColumnByNameAndOrdinal(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : NonSQLExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &view_name() const { return fields_.get<0>(); }
    const std::string &col_name() const { return fields_.get<1>(); }
    int32_t ordinal() const { return fields_.get<2>(); }
    int32_t expected_num_candidates() const { return fields_.get<3>(); }
    const std::optional<std::string> &view_ddl() const { return fields_.get<4>(); }
    bool resolved() const override { return false; }
    duckdb::LogicalType data_type() const override { throw std::logic_error("unresolved GetViewColumnByNameAndOrdinal.dataType"); }
    bool nullable() const override { throw std::logic_error("unresolved GetViewColumnByNameAndOrdinal.nullable"); }
    std::string node_name() const override { return "GetViewColumnByNameAndOrdinal"; }
    // Source stringArgs deliberately hides the repair DDL; structural identity
    // and JSON still retain it.
    std::string arg_string(int32_t) const override {
        return view_name() + ", " + col_name() + ", " + std::to_string(ordinal()) + ", " + std::to_string(expected_num_candidates());
    }
    std::string code_arguments() const override {
        return quote_json(view_name()) + ',' + quote_json(col_name()) + ',' + std::to_string(ordinal()) + ',' +
            std::to_string(expected_num_candidates()) + ',' + (view_ddl() ? quote_json(*view_ddl()) : "null");
    }
    JsonFields json_fields() const override {
        return {{"viewName", quote_json(view_name())}, {"colName", quote_json(col_name())}, {"ordinal", std::to_string(ordinal())},
            {"expectedNumCandidates", std::to_string(expected_num_candidates())}, {"viewDDL", view_ddl() ? quote_json(*view_ddl()) : "null"}};
    }
    void Trace(cppgc::Visitor *v) const override { NonSQLExpression::Trace(v); fields_.Trace(v); }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("GetViewColumnByNameAndOrdinal is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<GetViewColumnByNameAndOrdinal>::make(access, view_name(), col_name(), ordinal(), expected_num_candidates(), view_ddl());
    }
    bool same_parameters(const Expression &e) const override {
        const auto &other = static_cast<const GetViewColumnByNameAndOrdinal &>(e);
        return view_name() == other.view_name() && col_name() == other.col_name() && ordinal() == other.ordinal() &&
            expected_num_candidates() == other.expected_num_candidates() && view_ddl() == other.view_ddl();
    }
    size_t parameter_hash() const override {
        size_t hash = std::hash<std::string>{}(view_name());
        const auto add = [&](size_t value) { hash ^= value + 0x9e3779b9 + (hash << 6) + (hash >> 2); };
        add(std::hash<std::string>{}(col_name())); add(std::hash<int32_t>{}(ordinal()));
        add(std::hash<int32_t>{}(expected_num_candidates())); add(std::hash<std::optional<std::string>>{}(view_ddl()));
        return hash;
    }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
