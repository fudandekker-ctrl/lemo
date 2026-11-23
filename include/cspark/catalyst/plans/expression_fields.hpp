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
    template<class T> void append(const std::shared_ptr<const T> &value) {
        if constexpr (std::is_base_of_v<Expression, T>) { if (value) expressions_.push_back(value); }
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
    template<class T> std::shared_ptr<const T> rewrite(const std::shared_ptr<const T> &value) {
        if constexpr (std::is_base_of_v<Expression, T>) {
            if (!value) return value;
            if (index_ == replacement_.size()) throw std::invalid_argument("too few replacement expression fields");
            auto result = std::dynamic_pointer_cast<const T>(replacement_[index_++]);
            if (!result) throw std::invalid_argument("replacement expression field has incompatible type");
            return result;
        } else return value;
    }
    template<class T> std::optional<T> rewrite(const std::optional<T> &value) {
        return value ? std::optional<T>(rewrite(*value)) : std::nullopt;
    }
    template<class T> std::vector<T> rewrite(const std::vector<T> &values) {
        std::vector<T> result;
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
