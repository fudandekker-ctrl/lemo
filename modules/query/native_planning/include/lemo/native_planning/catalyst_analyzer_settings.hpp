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
#include "lemo/catalyst/analysis/relation_resolution.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/planning_sql_conf.hpp"
#include "lemo/native_planning/planning_connection.hpp"
#include <duckdb.hpp>
namespace lemo {
// Builds collaborators for the original Analyzer and its original batches.
// Catalog/registry and configuration remain Session-owned authorities. The host
// must install its real SQLConfRuntime before construction, and activate exactly
// query_conf while using the resulting Analyzer. This factory installs neither.
// Native helpers each strongly own connection; the caller still serializes use
// of this query connection. No views, catalog implementation or stage overrides
// are manufactured. Optional internal registry is shared with FunctionResolution.
catalyst::AnalyzerSettings make_native_read_analyzer_settings(
    catalyst::PlanningOwnerAccess &,
    NativePlanningConnection,
    catalyst::PlanningBorrow<const catalyst::CatalogManager>,
    catalyst::PlanningBorrow<const catalyst::HintErrorHandler>,
    catalyst::NativeSQLConfLease,
    catalyst::PlanningClosure<bool(const std::string &, const std::string &)> names,
    catalyst::PlanningBorrow<const catalyst::FunctionRegistry> internal_registry = {},
    catalyst::RelationResolutionSettings::LookupPersistentView persistent_view_lookup = {},
    bool describe_functions = false);
} // namespace lemo
