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
#include "cspark/catalyst/expressions/expects_input_types.hpp"
namespace cspark::catalyst {
class DateAdd final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<DateAdd>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr start_date, Ptr days) {
        Children input{std::move(start_date), std::move(days)};
        auto origin = capture_origin(); auto children = BinaryLike<Expression>::prepare_children(access, std::move(input));
        return {std::move(origin), std::move(children)};
    }
public:
    DateAdd(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    Ptr start_date() const { return left(); }
    Ptr days() const { return right(); }
    InputTypes input_types() const override;
    std::string arg_string(size_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"startDate", left()->to_json()}, {"days", right()->to_json()}}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DATE; }
    bool null_intolerant() const override { return true; }
    // DuckDB owns checked native date arithmetic; never erase its errors.
    bool throwable() const override { return true; }
    std::string node_name() const override { return "DateAdd"; }
    std::string pretty_name() const override { return "date_add"; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<DateAdd>::make(access, children[0], children[1]);
    }
};
class DateSub final : public InputTypesExpression<BinaryExpression> {
    using Shape = InputTypesExpression<BinaryExpression>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; };
    friend struct NodeFactory<DateSub>;
    static GCArgs prepare(PlanningOwnerAccess &access, Ptr start_date, Ptr days) {
        Children input{std::move(start_date), std::move(days)};
        auto origin = capture_origin(); auto children = BinaryLike<Expression>::prepare_children(access, std::move(input));
        return {std::move(origin), std::move(children)};
    }
public:
    DateSub(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Shape(access, std::move(args.origin), std::move(args.children)) {}
    Ptr start_date() const { return left(); }
    Ptr days() const { return right(); }
    InputTypes input_types() const override;
    std::string arg_string(size_t fields) const override { return left()->simple_string(fields) + ", " + right()->simple_string(fields); }
    std::string code_arguments() const override { return left()->as_code() + "," + right()->as_code(); }
    JsonFields json_fields() const override { return {{"startDate", left()->to_json()}, {"days", right()->to_json()}}; }
    duckdb::LogicalType data_type() const override { return duckdb::LogicalType::DATE; }
    bool null_intolerant() const override { return true; }
    // DuckDB owns checked native date arithmetic; never erase its errors.
    bool throwable() const override { return true; }
    std::string node_name() const override { return "DateSub"; }
    std::string pretty_name() const override { return "date_sub"; }
protected:
    bool same_parameters(const Expression &) const override { return true; }
    size_t parameter_hash() const override { return 0; }
    Ptr copy_with_children(Children children) const override {
        auto access = execution::CurrentAccess::get(); return NodeFactory<DateSub>::make(access, children[0], children[1]);
    }
};
} // namespace cspark::catalyst
