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
// Language adaptation for Product argument traversal. SQL types, maps, plan
// pointers and other constructor values remain opaque. Only explicitly passed
// expression/optional/sequence fields participate, in declaration order.
class ExpressionFieldCollector {
public:
    template<class T> void append(const T &) {}
    template<class T> void append(const execution::PlanningBorrow<const T> &value) {
        if constexpr (std::is_base_of_v<Expression, T>) { if (value) expressions_.push_back(value); }
    }
    template<class T> void append(const cppgc::Member<T> &value) {
        if constexpr (std::is_base_of_v<Expression, std::remove_const_t<T>>) {
            auto access = execution::CurrentAccess::get();
            append(access.local(value));
        }
    }
    template<class T> void append(const PlanningChildrenView<T> &values) {
        for (const auto &value : values) append(value);
    }
    template<class T> void append(const std::optional<T> &value) { if (value) append(*value); }
    template<class T> void append(const std::vector<T> &values) { for (const auto &value : values) append(value); }
    const auto &expressions() const { return expressions_; }
private:
    std::vector<Expression::Ptr> expressions_;
};
template<class... T> std::vector<Expression::Ptr> collect_expression_arguments(const T &...fields) {
    ExpressionFieldCollector collector;
    (collector.append(fields), ...);
    return collector.expressions();
}
class ExpressionFieldRewriter {
public:
    explicit ExpressionFieldRewriter(const std::vector<Expression::Ptr> &replacement) : replacement_(replacement) {}
    template<class T> T rewrite(const T &value) { return value; }
    template<class T> execution::PlanningBorrow<const T> rewrite(const execution::PlanningBorrow<const T> &value) {
        if constexpr (std::is_base_of_v<Expression, T>) {
            if (!value) return value;
            if (index_ == replacement_.size()) throw std::invalid_argument("too few replacement expression fields");
            auto access = execution::CurrentAccess::get();
            auto result = access.template cast<const T>(replacement_[index_++]);
            if (!result) throw std::invalid_argument("replacement expression field has incompatible type");
            return result;
        } else return value;
    }
    template<class T> execution::PlanningBorrow<T> rewrite(const cppgc::Member<T> &value) {
        auto access = execution::CurrentAccess::get();
        return rewrite(access.local(value));
    }
    template<class T> auto rewrite(const std::optional<T> &value) {
        using Local = decltype(rewrite(std::declval<const T &>()));
        return value ? std::optional<Local>(rewrite(*value)) : std::nullopt;
    }
    template<class T> auto rewrite(const std::vector<T> &values) {
        using Local = decltype(rewrite(std::declval<const T &>()));
        std::vector<Local> result;
        result.reserve(values.size());
        for (const auto &value : values) result.push_back(rewrite(value));
        return result;
    }
    template<class T> auto rewrite(const PlanningChildrenView<T> &values) {
        std::vector<execution::PlanningBorrow<T>> result;
        result.reserve(values.size());
        for (const auto &value : values) result.push_back(rewrite(value));
        return result;
    }
    void require_consumed() const {
        if (index_ != replacement_.size()) throw std::invalid_argument("unused replacement expression fields");
    }
private:
    const std::vector<Expression::Ptr> &replacement_;
    size_t index_ = 0;
};
} // namespace cspark::catalyst
