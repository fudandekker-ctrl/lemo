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
// Fixed Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <vector>
namespace lemo::test { struct ExperimentalMethodsAccess; }
namespace lemo::catalyst { class LogicalPlan; template<class> class Rule; }
namespace lemo::execution { class SparkStrategy; }
namespace lemo::sql {
// Source sql.ExperimentalMethods; owned by the SQL execution composition layer,
// not the lower-level sql/internal configuration module.
class ExperimentalMethods final : public execution::PlanningHeapObject {
    using StoredStrategies = std::vector<cppgc::Member<const execution::SparkStrategy>>;
    using StoredOptimizations = std::vector<cppgc::Member<const catalyst::Rule<catalyst::LogicalPlan>>>;
    struct GCArgs { std::tuple<StoredStrategies, StoredOptimizations> fields; };
    struct Prepared { GCArgs args; };
    friend struct catalyst::NodeFactory<ExperimentalMethods>;
    static Prepared prepare(execution::PlanningOwnerAccess &) { return {{{{}, {}}}}; }
public:
    using Ptr = execution::PlanningBorrow<const ExperimentalMethods>;
    using Strategies = std::vector<execution::PlanningBorrow<const execution::SparkStrategy>>;
    using Optimizations = std::vector<execution::PlanningBorrow<const catalyst::Rule<catalyst::LogicalPlan>>>;
    ExperimentalMethods(execution::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    Strategies extra_strategies() const;
    Optimizations extra_optimizations() const;
    Ptr clone() const;
    void Trace(cppgc::Visitor *) const override;
private:
    // Mutable injection is restricted to test fixtures; product consumers read only.
    friend struct lemo::test::ExperimentalMethodsAccess;
    void set_extra_strategies(Strategies) const;
    void set_extra_optimizations(Optimizations) const;
    mutable catalyst::PlanningFields<StoredStrategies, StoredOptimizations> fields_;
};
} // namespace lemo::sql
