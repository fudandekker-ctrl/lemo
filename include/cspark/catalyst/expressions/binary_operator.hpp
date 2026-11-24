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
class BinaryOperator : public InputTypesExpression<BinaryExpression> {
public:
    virtual NativeInputType input_type() const = 0;
    virtual std::string symbol() const = 0;
    virtual std::string sql_operator() const { return symbol(); }
    InputTypes input_types() const override { return {input_type(),input_type()}; }
    TypeCheckResult check_input_data_types() const override {
        const auto l = left()->data_type(), r = right()->data_type();
        if (!same_type(l,r)) return {TypeCheckResult::Kind::DataTypeMismatch,"BINARY_OP_DIFF_TYPES",{{"left",l.ToString()},{"right",r.ToString()}}};
        const auto expected = input_type();
        if (!expected.accepts_type(l)) return {TypeCheckResult::Kind::DataTypeMismatch,"BINARY_OP_WRONG_TYPE",{{"inputType",expected.sql()},{"actualDataType",l.ToString()}}};
        return {};
    }
    std::string sql() const override { return '(' + left()->sql() + ' ' + sql_operator() + ' ' + right()->sql() + ')'; }
protected:
    BinaryOperator(Ptr left,Ptr right) : InputTypesExpression(std::move(left),std::move(right)) {}
    BinaryOperator(PreparedOrigin &&origin, BinaryLike<Expression>::PreparedChildren &&children) noexcept
        : InputTypesExpression(std::move(origin), std::move(children)) {}
    virtual bool same_type(const duckdb::LogicalType &left,const duckdb::LogicalType &right) const {
        return left.EqualsIncludingCollation(right);
    }
};
} // namespace cspark::catalyst
