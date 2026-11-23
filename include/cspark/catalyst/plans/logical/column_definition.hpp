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
#include "cspark/catalyst/expressions/unevaluable.hpp"
namespace cspark::catalyst {
class ColumnDefaultValue;
class DefaultValueExpression final : public UnevaluableExpression<UnaryExpression> {
public:
    DefaultValueExpression(Ptr child, std::string original_sql) : UnevaluableExpression(std::move(child)), sql_(std::move(original_sql)) {}
    const std::string &original_sql() const { return sql_; }
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    std::shared_ptr<const ColumnDefaultValue> to_v2(const std::string &, const std::string &) const {
        throw std::logic_error("Unsupported DefaultValueExpression V2 column default metadata conversion");
    }
    std::string node_name() const override { return "DefaultValueExpression"; }
    std::string arg_string(size_t) const override { return sql_; }
    std::string code_arguments() const override { return child()->as_code() + ',' + quote_json(sql_); }
    JsonFields json_fields() const override { return {{"originalSQL", quote_json(sql_)}, {"child", child()->to_json()}}; }
protected:
    Ptr copy_with_children(Children c) const override { if (c.size() != 1) throw std::invalid_argument("DefaultValueExpression arity"); return std::make_shared<DefaultValueExpression>(c[0], sql_); }
    bool same_parameters(const Expression &e) const override { return sql_ == static_cast<const DefaultValueExpression &>(e).sql_; }
    size_t parameter_hash() const override { return std::hash<std::string>{}(sql_); }
private:
    const std::string sql_;
};
} // namespace cspark::catalyst
