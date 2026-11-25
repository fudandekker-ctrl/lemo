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

// C++ adaptation of Spark 4.0.1 AQEOptimizer.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/catalyst/plans/logical/logical_plan_integrity.hpp"
#include "lemo/catalyst/optimizer/convert_to_local_relation.hpp"
#include "lemo/catalyst/optimizer/eliminate_limits.hpp"
#include "lemo/execution/adaptive/aqe_propagate_empty_relation.hpp"
#include "lemo/execution/adaptive/dynamic_join_selection.hpp"
namespace lemo::execution::adaptive {
// Native collaborators for the original rules; never a replacement default rule list.
struct AQEOptimizerInputs {
    PlanningBorrow<const catalyst::LocalRelationEvaluator> local_relations;
    AQEPropagateEmptyRelation::AllNullKeys all_null_keys;
    bool optimize_null_aware_anti_join = true;
    catalyst::CastSupport::CastFactory cast;
    catalyst::AliasProjectionOptions alias_projection;
    catalyst::EliminateLimitsOptions limits;
    catalyst::ExtractEquiJoinKeys::DefaultLiteralFactory default_literals;
    catalyst::ExprUtils::GroupingTypeCheck grouping_type_check;
    catalyst::PlanningClosure<void(catalyst::PlanChangeLogLevel, const std::string &)> log_sink;
};
class AQEOptimizer : public catalyst::RuleExecutor<catalyst::LogicalPlan> {
    using Conf = catalyst::QualifiedNative<catalyst::NativeSQLConfLease>;
    using Grouping = catalyst::FieldCodec<catalyst::ExprUtils::GroupingTypeCheck>::Stored;
    using Log = catalyst::FieldCodec<decltype(AQEOptimizerInputs::log_sink)>::Stored;
protected:
    struct GCArgs { std::tuple<Conf, StoredBatches, Grouping, Log> fields; };
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::NativeSQLConfLease,
        AQEOptimizerInputs, std::vector<Batch::RulePtr> extended_runtime_optimizer_rules = {});
private:
    friend struct catalyst::NodeFactory<AQEOptimizer>;
public:
    AQEOptimizer(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RuleExecutor(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { RuleExecutor::Trace(visitor); fields_.Trace(visitor); }
    Ptr execute(const Ptr &) const override;
protected:
    std::string name() const override { return "org.apache.spark.sql.execution.adaptive.AQEOptimizer"; }
    std::vector<Batch> batches() const final;
    catalyst::RuleExecutorSettings settings() const override;
    std::optional<std::string> validate_plan_changes(const Ptr &, const Ptr &) const override;
    std::optional<std::string> validate_plan_changes_lightweight(const Ptr &, const Ptr &) const override;
private:
    const catalyst::NativeSQLConfLease &configuration() const { return fields_.get<0>().get(); }
    void log_info(const std::string &) const;
    catalyst::PlanningFields<Conf, StoredBatches, Grouping, Log> fields_;
};
} // namespace lemo::execution::adaptive
