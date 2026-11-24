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
#include "cspark/cli/native_read_session.hpp"
#include "cspark/execution/planning_heap.hpp"
#include "cspark/cli/native_rdd_execution.hpp"
#include "cspark/native_planning/catalyst_query.hpp"
#include "cspark/plan/source_partitions.hpp"
#include "cspark/native_planning/runtime.hpp"
#include "cspark/rdd/native_spark_context.hpp"
namespace cspark {
class NativeRDDPlanningServices;
// Real host adapters for the bounded native entry, not test providers. Catalog
// metadata outside the bound read domain fails explicitly, including namespace
// and builtin/function lookup. No namespace or builtin registry is invented.
std::shared_ptr<catalyst::CatalogManager> make_bound_native_read_catalog();
std::shared_ptr<const NativeReadAnalysisDiagnostics> make_native_read_log_diagnostics();
// Capture the actual invoking native stack. No SQL source location is claimed;
// platforms without a native stack facility reject instead of returning a label.
NativeSparkContext::NativeCallSiteCapture native_read_stack_call_site_capture();
// Application-owned environment, shared across requests. Each request and each
// native compilation obtains a separate Connection from this exact runtime.
// The entry composes a real planning-only RDD provider, never Worker callbacks.
// Compilation and retained observers share this application heap host owner;
// the host facade stays private and observer leases have no close authority.
class NativeReadPlanningApplication final {
public:
    NativeReadPlanningApplication(std::shared_ptr<NativePlanningRuntime>,
        std::shared_ptr<NativeSparkContext>, std::shared_ptr<catalyst::CatalogManager>,
        std::shared_ptr<catalyst::HintErrorHandler>, std::shared_ptr<sql::ExperimentalMethods>,
        std::shared_ptr<const NativeReadAnalysisDiagnostics>);
    // Explicit new chain only. The caller supplies actual query SQLConf (with
    // the required explicit optimizer exclusions), source policy and compilation
    // identities. This method never creates/finishes a read pin, attaches an
    // ExecutionLifecycle or falls back to the old whole-query planner.
    // storage_output_schema, when provided, is the caller's existing EP storage
    // contract; the RDD adapter validates it without renaming public ordinals.
    NativeRDDExecution compile(const NativeQuery &, TableCatalog fixed,
        std::shared_ptr<sql::internal::SQLConf>, NativeReadSessionOptions,
        physical::SourceDomainSplitProvider, physical::PlanIdentity, physical::SessionId,
        const PlanningCheck &, const std::optional<Schema> &storage_output_schema = {}) const;
private:
    const std::shared_ptr<execution::PlanningHeapHost> planning_heap_;
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    const std::shared_ptr<NativeSparkContext> context_;
    const std::shared_ptr<catalyst::CatalogManager> catalog_;
    const std::shared_ptr<catalyst::HintErrorHandler> hints_;
    const std::shared_ptr<sql::ExperimentalMethods> experimental_;
    const std::shared_ptr<const NativeReadAnalysisDiagnostics> diagnostics_;
    const std::shared_ptr<const NativeRDDPlanningServices> planning_services_;
};
} // namespace cspark
