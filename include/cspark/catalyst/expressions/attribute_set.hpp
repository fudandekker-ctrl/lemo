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
#include "cspark/catalyst/expressions/named_expression.hpp"
#include <unordered_set>

namespace cspark::catalyst {
struct AttributeEquals {
    bool operator()(const AttributePtr &, const AttributePtr &) const;
};
struct AttributeHash { size_t operator()(const AttributePtr &) const; };
class AttributeSet {
public:
    AttributeSet() = default;
    explicit AttributeSet(AttributePtr);
    static AttributeSet from_expressions(const std::vector<Expression::Ptr> &);
    static AttributeSet from_attribute_sets(const std::vector<AttributeSet> &);
    bool contains(const NamedExpression &) const;
    bool empty() const { return ordered_.empty(); }
    size_t size() const { return ordered_.size(); }
    const std::vector<AttributePtr> &iterator() const { return ordered_; }
    std::vector<AttributePtr> to_seq() const;
    AttributeSet added(AttributePtr) const;
    AttributeSet removed(AttributePtr) const;
    AttributeSet united(const AttributeSet &) const;
    AttributeSet difference(const AttributeSet &) const;
    AttributeSet intersect(const AttributeSet &) const;
    AttributeSet filter(const std::function<bool(const AttributePtr &)> &) const;
    bool subset_of(const AttributeSet &) const;
    bool operator==(const AttributeSet &) const;
    size_t hash_code() const;
private:
    void add(AttributePtr);
    std::vector<AttributePtr> ordered_;
    std::unordered_set<AttributePtr, AttributeHash, AttributeEquals> members_;
};
} // namespace cspark::catalyst
