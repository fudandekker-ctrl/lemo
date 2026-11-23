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
#include <unordered_set>

namespace cspark::catalyst {
struct ExpressionHash { size_t operator()(const Expression::Ptr &e) const { return e->hash_code(); } };
struct StructuralExpressionEquals { bool operator()(const Expression::Ptr &a, const Expression::Ptr &b) const { return a->fast_equals(*b); } };
class ExpressionSet {
public:
    ExpressionSet() = default;
    explicit ExpressionSet(std::vector<Expression::Ptr> expressions);
    bool contains(const Expression::Ptr &) const;
    size_t size() const { return originals_.size(); }
    bool empty() const { return originals_.empty(); }
    const std::vector<Expression::Ptr> &iterator() const { return originals_; }
    ExpressionSet added(Expression::Ptr) const;
    ExpressionSet removed(const Expression::Ptr &) const;
    ExpressionSet concat(const std::vector<Expression::Ptr> &) const;
    ExpressionSet difference(const std::vector<Expression::Ptr> &) const;
    ExpressionSet filter(const std::function<bool(const Expression::Ptr &)> &) const;
    ExpressionSet filter_not(const std::function<bool(const Expression::Ptr &)> &) const;
    ExpressionSet map(const std::function<Expression::Ptr(const Expression::Ptr &)> &) const;
    ExpressionSet flat_map(const std::function<std::vector<Expression::Ptr>(const Expression::Ptr &)> &) const;
    bool operator==(const ExpressionSet &) const;
    size_t hash_code() const;
private:
    void add(Expression::Ptr);
    void remove(const Expression::Ptr &);
    std::unordered_set<Expression::Ptr, ExpressionHash, StructuralExpressionEquals> base_;
    std::vector<Expression::Ptr> originals_;
};
} // namespace cspark::catalyst
