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
public:
    DateAdd(Ptr start_date, Ptr days) : InputTypesExpression(std::move(start_date), std::move(days)) {
        if (!left() || !right()) throw std::invalid_argument("null DateAdd child");
    }
    const Ptr &start_date() const { return left(); }
    const Ptr &days() const { return right(); }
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
        return std::make_shared<DateAdd>(children[0], children[1]);
    }
};
class DateSub final : public InputTypesExpression<BinaryExpression> {
public:
    DateSub(Ptr start_date, Ptr days) : InputTypesExpression(std::move(start_date), std::move(days)) {
        if (!left() || !right()) throw std::invalid_argument("null DateSub child");
    }
    const Ptr &start_date() const { return left(); }
    const Ptr &days() const { return right(); }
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
        return std::make_shared<DateSub>(children[0], children[1]);
    }
};
} // namespace cspark::catalyst
