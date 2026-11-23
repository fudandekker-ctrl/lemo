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
#include "cspark/catalyst/plans/logical/set_operation_backend.hpp"
namespace cspark::catalyst {
class ReplaceDeduplicateWithAggregate final : public Rule<LogicalPlan> {
public:
    explicit ReplaceDeduplicateWithAggregate(std::shared_ptr<const SetOperationBackend> backend)
        : Rule("org.apache.spark.sql.catalyst.optimizer.ReplaceDeduplicateWithAggregate"), backend_(std::move(backend)) {
        if (!backend_) throw std::invalid_argument("missing native set-operation backend");
    }
    Ptr apply(const Ptr &) const override;
private:
    const std::shared_ptr<const SetOperationBackend> backend_;
};
class ReplaceIntersectWithSemiJoin final : public Rule<LogicalPlan> {
public:
    explicit ReplaceIntersectWithSemiJoin(std::shared_ptr<const SetOperationBackend> backend)
        : Rule("org.apache.spark.sql.catalyst.optimizer.ReplaceIntersectWithSemiJoin"), backend_(std::move(backend)) {
        if (!backend_) throw std::invalid_argument("missing native set-operation backend");
    }
    Ptr apply(const Ptr &) const override;
private:
    const std::shared_ptr<const SetOperationBackend> backend_;
};
class ReplaceExceptWithAntiJoin final : public Rule<LogicalPlan> {
public:
    explicit ReplaceExceptWithAntiJoin(std::shared_ptr<const SetOperationBackend> backend)
        : Rule("org.apache.spark.sql.catalyst.optimizer.ReplaceExceptWithAntiJoin"), backend_(std::move(backend)) {
        if (!backend_) throw std::invalid_argument("missing native set-operation backend");
    }
    Ptr apply(const Ptr &) const override;
private:
    const std::shared_ptr<const SetOperationBackend> backend_;
};
class RewriteExceptAll final : public Rule<LogicalPlan> {
public:
    explicit RewriteExceptAll(std::shared_ptr<const SetOperationBackend> backend)
        : Rule("org.apache.spark.sql.catalyst.optimizer.RewriteExceptAll"), backend_(std::move(backend)) {
        if (!backend_) throw std::invalid_argument("missing native set-operation backend");
    }
    Ptr apply(const Ptr &) const override;
private:
    const std::shared_ptr<const SetOperationBackend> backend_;
};
class RewriteIntersectAll final : public Rule<LogicalPlan> {
public:
    explicit RewriteIntersectAll(std::shared_ptr<const SetOperationBackend> backend)
        : Rule("org.apache.spark.sql.catalyst.optimizer.RewriteIntersectAll"), backend_(std::move(backend)) {
        if (!backend_) throw std::invalid_argument("missing native set-operation backend");
    }
    Ptr apply(const Ptr &) const override;
private:
    const std::shared_ptr<const SetOperationBackend> backend_;
};
} // namespace cspark::catalyst
