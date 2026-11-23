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
#include "cspark/catalyst/expressions/expression_set.hpp"
#include <mutex>
#include "cspark/catalyst/expressions/default_literal_factory.hpp"

namespace cspark::catalyst {
struct ExpressionSetHash { size_t operator()(const ExpressionSet &key) const { return key.hash_code(); } };
using DistinctKeys = std::unordered_set<ExpressionSet, ExpressionSetHash>;
struct DistinctKeyOptions {
    bool propagate_distinct_keys_enabled = true;
    DefaultLiteralFactory default_literal;
};
template<class PlanType> class DistinctKeyVisitor;
// LogicalPlanDistinctKeys.scala self-type and lazy val. Unlike statsCache,
// this value has no invalidation API and captures the first successful call's
// configuration. call_once retains Scala lazy-val publication and retry.
template<class PlanType> class LogicalPlanDistinctKeys {
public:
    virtual ~LogicalPlanDistinctKeys() = default;
    virtual DistinctKeys distinct_keys(const DistinctKeyOptions &options) const {
        std::call_once(distinct_keys_once_, [&] {
            const auto &self = static_cast<const PlanType &>(*this);
            distinct_keys_ = options.propagate_distinct_keys_enabled ? DistinctKeyVisitor<PlanType>::visit(self, options) : DistinctKeys{};
        });
        return distinct_keys_;
    }
private:
    mutable std::once_flag distinct_keys_once_;
    mutable DistinctKeys distinct_keys_;
};
} // namespace cspark::catalyst
