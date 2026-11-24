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
#include "cspark/catalyst/expressions/expression.hpp"
#include <duckdb/common/types/value.hpp>

namespace cspark::catalyst {
class Literal final : public LeafExpression {
public:
    explicit Literal(duckdb::Value value);
    Literal(duckdb::Value value, TypeAnnotationsPtr annotations);
    const duckdb::Value &value() const { return value_; }
    TypeAnnotationsPtr type_annotations() const override { return annotations_; }
    duckdb::LogicalType data_type() const override { return value_.type(); }
    bool foldable() const override { return true; }
    bool nullable() const override { return value_.IsNull(); }
    std::string node_name() const override { return "Literal"; }
    std::string simple_string(size_t = 25) const override { return value_.ToString(); }
    std::string arg_string(size_t) const override { return value_.ToString(); }
    std::string sql() const override { return value_.ToSQLString(); }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    static const std::shared_ptr<const Literal> &true_literal();
    static const std::shared_ptr<const Literal> &false_literal();
protected:
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    Ptr copy_with_children(Children) const override;
    std::vector<TreePattern> node_patterns() const override;
private:
    struct Prepared {
        PreparedOrigin origin;
        LeafLike<Expression>::PreparedChildren children;
        duckdb::Value value;
        TypeAnnotationsPtr annotations;
    };
    static Prepared prepare(duckdb::Value &&);
    static Prepared prepare(duckdb::Value &&, TypeAnnotationsPtr &&);
    explicit Literal(Prepared &&) noexcept;
    const duckdb::Value value_;
    const TypeAnnotationsPtr annotations_;
};
// Exact source extractor, not a numeric cast or foldable-expression evaluator.
struct IntegerLiteral {
    static std::optional<int32_t> unapply(const Expression &);
};
} // namespace cspark::catalyst
