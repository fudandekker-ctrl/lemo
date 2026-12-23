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

// C++ adaptation of Spark 4.0.1 DynamicJoinSelection.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/catalyst/planning/patterns.hpp"
#include "lemo/rdd/map_output_statistics.hpp"
namespace lemo::execution { class SparkPlan; }
namespace lemo::execution::adaptive {
// Observation only. The caller must prove the candidate and selected input
// identities before supplying the original per-bucket byte vectors.
enum class BroadcastReview { Skip, Keep, WouldReject };
struct LateProbeEvidence {
    bool optional_left_outer_build_right = false;
    bool adaptive_broadcast = false;
    bool dynamic_selection = false;
    bool explicit_strategy = false;
    bool alternative_strategy = false;
    bool probe_published = false;
    bool build_published = false;
    bool inputs_bound = false;
};
class ShuffleQueryStageExec;
// Match occurrences in the installed and pending trees, not just shuffle ids.
bool late_probe_inputs_match(PlanningBorrow<const SparkPlan> installed, PlanningBorrow<const SparkPlan> candidate,
    PlanningBorrow<const ShuffleQueryStageExec> probe, PlanningBorrow<const ShuffleQueryStageExec> build);
// Derive only the planner facts. Stage visibility and selected generations
// must still be checked by the owner of the pending proposal.
LateProbeEvidence late_probe_policy(const SparkPlan &original, const SparkPlan &candidate,
    const sql::internal::SQLConf &conf);
BroadcastReview review_late_probe(const LateProbeEvidence &, const MapOutputStatistics *probe,
    const MapOutputStatistics *build, double threshold);

class DynamicJoinSelection final : public catalyst::Rule<catalyst::LogicalPlan> {
    using Defaults = catalyst::ExtractEquiJoinKeys::DefaultLiteralFactory;
    using StoredDefaults = catalyst::FieldCodec<Defaults>::Stored;
    struct GCArgs { std::string name; std::tuple<StoredDefaults> fields; };
    friend struct catalyst::NodeFactory<DynamicJoinSelection>;
    static GCArgs prepare(PlanningOwnerAccess &access, Defaults defaults = {}) {
        return {rule_identifier,
            {catalyst::FieldCodec<Defaults>::store(access, std::move(defaults))}};
    }
public:
    static constexpr const char *rule_identifier = "org.apache.spark.sql.execution.adaptive.DynamicJoinSelection";
    DynamicJoinSelection(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    bool has_many_empty_partitions(const MapOutputStatistics &) const;
    bool prefer_shuffled_hash_join(const MapOutputStatistics &) const;
    std::optional<catalyst::JoinStrategyHint> select_join_strategy(const catalyst::Join &, bool is_left) const;
    catalyst::PlanningFields<StoredDefaults> fields_;
};
} // namespace lemo::execution::adaptive
