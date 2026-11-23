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
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include "cspark/catalyst/expressions/map_sort.hpp"
namespace cspark::catalyst {
class InsertMapSortExpression {
public:
    static bool map_type_exists_recursively(const Expression::Ptr &);
    static Expression::Ptr insert_map_sort_recursively(const Expression::Ptr &, const MapSortBackend &);
};
class InsertMapSortInGroupingExpressions final : public Rule<LogicalPlan> {
public:
    explicit InsertMapSortInGroupingExpressions(std::shared_ptr<const MapSortBackend> backend)
        : Rule("org.apache.spark.sql.catalyst.optimizer.InsertMapSortInGroupingExpressions"), backend_(std::move(backend)) {
        if (!backend_) throw std::invalid_argument("missing native MAP semantics backend");
    }
    Ptr apply(const Ptr &) const override;
private:
    const std::shared_ptr<const MapSortBackend> backend_;
};
class InsertMapSortInRepartitionExpressions final : public Rule<LogicalPlan> {
public:
    explicit InsertMapSortInRepartitionExpressions(std::shared_ptr<const MapSortBackend> backend)
        : Rule("org.apache.spark.sql.catalyst.optimizer.InsertMapSortInRepartitionExpressions"), backend_(std::move(backend)) {
        if (!backend_) throw std::invalid_argument("missing native MAP semantics backend");
    }
    Ptr apply(const Ptr &) const override;
private:
    const std::shared_ptr<const MapSortBackend> backend_;
};
} // namespace cspark::catalyst
