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
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/optimizer/push_down_left_semi_anti_join.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <duckdb.hpp>
#include "lemo/native_planning/catalyst_optimizer_read.hpp"
namespace lemo {
// Local computation collaborators created for the current planning call.
// Each callback retains the supplied controlled connection; no SQLConf snapshot,
// ordinary OptimizerServices graph, or retained factory result is created here.
struct NativeOptimizerLocalServices {
    catalyst::PlanningBorrow<const catalyst::LocalRelationEvaluator> local_relations;
    catalyst::CastSupport::CastFactory cast;
    catalyst::EliminateLimitsOptions limits;
    catalyst::ExprUtils::GroupingTypeCheck grouping_type_check;
};
NativeOptimizerLocalServices make_native_optimizer_local_services(
    catalyst::PlanningOwnerAccess &, NativePlanningConnection);

// Capture estimation inputs at this call boundary. Requires a usable controlled
// connection; result callbacks retain it and recheck it on computation. This is
// not a reader of saved/materialized cache statistics.
catalyst::StatisticsOptions make_native_read_statistics_options(
    catalyst::PlanningOwnerAccess &, NativePlanningConnection, catalyst::NativeSQLConfLease);

// Uses the original Optimizer/SparkOptimizer assembly. Caller must explicitly
// configure the seven qualified native exclusions; this factory never edits
// SQLConf. The actual host activates query_conf and native TimeZone remains a
// real FinishAnalysis runtime dependency, with its original capture timing.
// CBO statistics and DP options are frozen together at factory creation. Both
// validation phases reject changes to those six SQLConf values, as for ANSI
// and case sensitivity; a later query creates a new factory snapshot.
// Local conversion retains nonempty zero-column Projects over their original
// supported source instead of materializing unsupported LocalTable leaves;
// empty zero-column and ordinary nonzero-column results still fold.
// Native callbacks retain this connection. The caller must exclusively own an
// idle connection for synchronous planning, outside active queries and native
// transaction callbacks: empty aggregate evaluation executes and completes an
// engine-owned empty-input plan. The production planning owner creates a fresh
// private connection for this scope; this factory does not synchronize shared
// connection access.
catalyst::OptimizerSettings make_native_read_optimizer_settings(
    catalyst::PlanningOwnerAccess &,
    NativePlanningConnection,
    catalyst::PlanningBorrow<const catalyst::CatalogManager>,
    catalyst::PlanningBorrow<const catalyst::HintErrorHandler>,
    catalyst::NativeSQLConfLease,
    catalyst::LeftSemiAntiPushDownOptions semi_anti_push_down = {}, NativeReadCacheLeaf cache_leaf = {});
} // namespace lemo
