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
#include "lemo/execution/exchange/ensure_requirements.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/catalyst/analysis/planning_native_error.hpp"

namespace lemo::execution { class UnsupportedNativePreparation; }
namespace lemo::catalyst {
template<> struct NativeQualification<execution::UnsupportedNativePreparation> {
    static void validate(const execution::UnsupportedNativePreparation &);
};
}

namespace lemo::execution {
// Immutable query-owned snapshot at the call boundary. This is the currently
// installed native batch preparation domain, not all Spark preparations.
struct NativeBatchPreparationOptions {
    exchange::EnsureRequirementsOptions requirements;
    bool remove_redundant_projects = true;
    bool ordering_aware_limit_offset = true;
    bool replace_hash_with_sort_aggregate = false;
    bool remove_redundant_sorts = true;
    bool remove_redundant_window_group_limits = true;
    bool optimize_out_repartition = true;
    bool adaptive_execution = false;
    bool exchange_reuse = false;
    bool subquery_reuse = false;
    using Stored = std::tuple<exchange::EnsureRequirements::StoredOptions, bool, bool, bool, bool, bool,
        bool, bool, bool, bool>;
    static Stored store(PlanningOwnerAccess &, const NativeBatchPreparationOptions &);
    static NativeBatchPreparationOptions read(PlanningOwnerAccess &, const Stored &);
};
class UnsupportedNativePreparation : public std::runtime_error,
        public catalyst::PlanningNativeError<UnsupportedNativePreparation> {
public:
    explicit UnsupportedNativePreparation(const std::string &reason)
        : std::runtime_error("Unsupported native batch preparation: " + reason) {}
};
using NativeBatchPreparationRules = std::vector<PlanningBorrow<const catalyst::Rule<SparkPlan>>>;
// Capability validation is a separate, mandatory preflight. It does not mutate
// tags, prepare/execute nodes or replace missing rules with identity rules.
// Opaque leaves may describe fixed scan inputs; their actual backend and input
// properties must still be proved by Stage/Task lowering. Only already-lowered
// ordinary scalar expressions backed by one-column SubqueryExec(maxNumRows=2)
// may carry subplans; logical/foreign/DPP/reused subquery descriptors are rejected.
void validate_native_batch_preparation_input(const SparkPlan::Ptr &,
    const NativeBatchPreparationOptions & = {});
// Postflight proves distribution/ordering only, not executable Task providers,
// native lowering, runtime attempts or source/Shuffle layout correctness.
void validate_native_batch_preparation_output(const SparkPlan::Ptr &,
    const NativeBatchPreparationOptions & = {});
// Assembly/introspection only; this is not a preparation entry point. Consumers
// use prepare_native_batch_plan so capability and physical checks cannot be
// forgotten. EnsureRequirements is present even with all optional cleanup off.
NativeBatchPreparationRules build_native_batch_preparations(const NativeBatchPreparationOptions & = {});
// Native Join orientation/key-slot adaptation, shared by ordinary and adaptive preparation.
// Idempotent; it retains public output identities and runs before requirements.
bool native_join_key_can_be_materialized(const catalyst::Expression::Ptr &);
SparkPlan::Ptr prepare_native_expression_keys(const SparkPlan::Ptr &);
SparkPlan::Ptr prepare_native_shuffle_join_keys(const SparkPlan::Ptr &);
// After physical requirements/cleanup, split mixed frames into existing
// WindowExec operators over one argument projection at the prepared input.
// The final projection preserves the original public output and identities.
SparkPlan::Ptr prepare_native_window_frames(const SparkPlan::Ptr &);
PlanningBorrow<const catalyst::Rule<SparkPlan>> native_window_frame_preparation();
// Window publishes source PP ordering, but its native materialized output does
// not certify EP ordering. Restore a real local Sort before an ordered Limit.
// Run after source cleanup, including AQE preparations/optimizations.
SparkPlan::Ptr prepare_native_window_consumers(const SparkPlan::Ptr &);
PlanningBorrow<const catalyst::Rule<SparkPlan>> native_window_consumer_preparation();
// Safe bounded entry: preflight -> mandatory native expression-key slots ->
// source fold/logging -> postflight. Slot preparation is independent of optional rules.
// No arbitrary rule injection; QueryExecution retains phase/tracker ownership
// and installs PlanSubqueries with the actual Session before this entry. Direct
// callers must supply already-lowered scalar descriptors; this function has no
// Session and does not construct subquery plans or collect their results.
SparkPlan::Ptr prepare_native_batch_plan(const SparkPlan::Ptr &,
    const NativeBatchPreparationOptions & = {}, catalyst::PlanChangeLogSettings = {});
} // namespace lemo::execution
namespace lemo::catalyst {
// This exact error owns only runtime_error's string, never a plan/cause field.
inline void NativeQualification<execution::UnsupportedNativePreparation>::validate(
        const execution::UnsupportedNativePreparation &) {}
}
