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
#include <cstdint>
#include "lemo/catalyst/expressions/expects_input_types.hpp"

namespace lemo::catalyst {
// A planning heap has one fixed owner thread for its entire lifetime. Only the
// owner can read its nodes, so a thread-local serial suffices even on shared
// heaps. Zero disables reuse outside analysis/optimization and on exhaustion.
class BinaryBindingCheckScope final {
public:
    BinaryBindingCheckScope() noexcept : previous_(current_) {
        current_ = last_ == UINT64_MAX ? 0 : ++last_;
    }
    ~BinaryBindingCheckScope() { current_ = previous_; }
    BinaryBindingCheckScope(const BinaryBindingCheckScope &) = delete;
    BinaryBindingCheckScope &operator=(const BinaryBindingCheckScope &) = delete;
    static uint64_t current() noexcept { return current_; }
private:
    inline static thread_local uint64_t current_ = 0;
    inline static thread_local uint64_t last_ = 0;
    const uint64_t previous_;
};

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
    BinaryOperator(PlanningOwnerAccess &access, PreparedOrigin &&origin,
            BinaryLike<Expression>::PreparedChildren &&children) noexcept
        : InputTypesExpression(access, std::move(origin), std::move(children)) {}
    virtual bool same_type(const duckdb::LogicalType &left,const duckdb::LogicalType &right) const {
        return left.EqualsIncludingCollation(right);
    }
};
} // namespace lemo::catalyst
