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
#include <type_traits>

namespace cspark::catalyst {
// Backend requirement descriptions, not Spark SQL data types or coercion rules.
// Additional abstract families must be backed by the native binder/type API.
class NativeInputType {
public:
    static NativeInputType any() { return NativeInputType(Kind::Any); }
    static NativeInputType exact(duckdb::LogicalType type) { return NativeInputType(Kind::Exact,std::move(type)); }
    static NativeInputType numeric() { return NativeInputType(Kind::Numeric); }
    static NativeInputType numeric_or_interval() { return NativeInputType(Kind::NumericOrInterval); }
    static NativeInputType decimal() { return NativeInputType(Kind::Decimal); }
    static NativeInputType integral() { return NativeInputType(Kind::Integral); }
    static NativeInputType array() { return NativeInputType(Kind::Array); }
    static NativeInputType map() { return NativeInputType(Kind::Map); }
    static NativeInputType string() { return NativeInputType(Kind::String); }
    static NativeInputType one_of(std::vector<NativeInputType> alternatives) {
        if (alternatives.empty()) throw std::invalid_argument("empty native input type collection");
        return NativeInputType(Kind::OneOf, {}, std::move(alternatives));
    }
    bool accepts_type(const duckdb::LogicalType &type) const {
        switch (kind_) {
        case Kind::OneOf: return std::any_of(alternatives_.begin(), alternatives_.end(),
            [&](const auto &alternative) { return alternative.accepts_type(type); });
        case Kind::Any: return true;
        case Kind::Exact: return type_->EqualsIncludingCollation(type);
        case Kind::Numeric: return type.IsNumeric();
        case Kind::Decimal: return type.id() == duckdb::LogicalTypeId::DECIMAL;
        case Kind::NumericOrInterval: return type.IsNumeric() || type.id() == duckdb::LogicalTypeId::INTERVAL;
        case Kind::Integral: return type.IsIntegral();
        case Kind::Array: return type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::ARRAY;
        case Kind::Map: return type.id() == duckdb::LogicalTypeId::MAP;
        case Kind::String: return type.id() == duckdb::LogicalTypeId::VARCHAR;
        }
        throw std::logic_error("invalid native input family");
    }
    std::string sql() const {
        switch (kind_) {
        case Kind::OneOf: {
            std::string result;
            for (const auto &alternative : alternatives_) {
                if (!result.empty()) result += " OR ";
                result += alternative.sql();
            }
            return '(' + result + ')';
        }
        case Kind::Any: return "ANY";
        case Kind::Exact: return type_->ToString();
        case Kind::Numeric: return "NUMERIC";
        case Kind::Decimal: return "DECIMAL";
        case Kind::NumericOrInterval: return "NUMERIC OR INTERVAL";
        case Kind::Integral: return "INTEGRAL";
        case Kind::String: return "VARCHAR";
        case Kind::Array: return "LIST OR ARRAY";
        case Kind::Map: return "MAP";
        }
        throw std::logic_error("invalid native input family");
    }
    const std::optional<duckdb::LogicalType> &native_type() const { return type_; }
    const std::vector<NativeInputType> &alternatives() const { return alternatives_; }
private:
    enum class Kind { Decimal, Numeric, OneOf, Any, Exact, Integral, String, NumericOrInterval, Array, Map };
    explicit NativeInputType(Kind kind, std::optional<duckdb::LogicalType> type = {},
        std::vector<NativeInputType> alternatives = {})
        : alternatives_(std::move(alternatives)), kind_(kind), type_(std::move(type)) {}
    const std::vector<NativeInputType> alternatives_;
    const Kind kind_;
    const std::optional<duckdb::LogicalType> type_;
};
class ExpectsInputTypes {
public:
    using InputTypes = std::vector<NativeInputType>;
    virtual ~ExpectsInputTypes() = default;
    virtual InputTypes input_types() const = 0;
    static TypeCheckResult check_input_data_types(const Expression::Children &, const InputTypes &);
};
class ImplicitCastInputTypes : public ExpectsInputTypes {};
template<class ExpressionBase, class InputTrait = ExpectsInputTypes>
class InputTypesExpression : public ExpressionBase, public InputTrait {
public:
    TypeCheckResult check_input_data_types() const override {
        return ExpectsInputTypes::check_input_data_types(this->children(), this->input_types());
    }
protected:
    template<class... Args> explicit InputTypesExpression(Args &&...args) : ExpressionBase(std::forward<Args>(args)...) {}
    template<class PreparedBase = ExpressionBase, std::enable_if_t<
        std::is_same_v<PreparedBase, BinaryExpression> && std::is_same_v<InputTrait, ExpectsInputTypes>, int> = 0>
    InputTypesExpression(typename PreparedBase::PreparedOrigin &&origin, typename PreparedBase::PreparedChildren &&children) noexcept
        : ExpressionBase(std::move(origin), std::move(children)) {}
};
template<class ExpressionBase> using ImplicitCastInputTypesExpression = InputTypesExpression<ExpressionBase, ImplicitCastInputTypes>;
} // namespace cspark::catalyst
