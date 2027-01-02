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
#include "lemo/plan/fixed_column_costs.hpp"
#include "lemo/cli/native_read_contracts.hpp"
#include "lemo/cli/native_adaptive_revision_factory.hpp"
#include "lemo/execution/planning_heap.hpp"
#include "lemo/cli/native_read_result.hpp"
#include "lemo/plan/native_query.hpp"
#include "lemo/native_planning/fixed_split_provider.hpp"
#include "lemo/spark_task/native_rdd_services.hpp"
#include "lemo/plan/source_partitions.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/fragment_read.hpp"
#include "lemo/rdd/native_spark_context.hpp"
namespace duckdb { class LogicalOperator; }
namespace lemo {
namespace fragment_job_detail { class ReadContract; }
struct FragmentReadProof;
struct ProjectionColumns;
class BoundProjectionRead;
class VerifiedProjection;
class NativeResultRecipe;
struct DuckDBProjection;
namespace native_preparation_detail { class ResultReaderPool; }
class NativeRDDPlanningServices;
// Real host adapters for the bounded native entry, not test providers. Catalog
// metadata outside the bound read domain fails explicitly, including namespace
// and builtin/function lookup. No namespace or builtin registry is invented.
execution::PlanningBorrow<const catalyst::CatalogManager> make_bound_native_read_catalog(execution::PlanningOwnerAccess &);
NativeReadAnalysisDiagnostics::Ptr make_native_read_log_diagnostics(execution::PlanningOwnerAccess &);
// Capture the actual invoking native stack. No SQL source location is claimed;
// platforms without a native stack facility reject instead of returning a label.
// macOS normally retains image UUID/__TEXT offset/address for offline diagnosis;
// explicit query trace requests the original detailed symbol text. Other Unix
// hosts, and frames without a platform image identity, retain the symbol fallback.
NativeSparkContext::NativeCallSiteCapture native_read_stack_call_site_capture();
// Application-owned environment, shared across requests. Each request and each
// native compilation obtains a separate Connection from this exact runtime.
// The entry composes a real planning-only RDD provider, never Worker callbacks.
// Each default compilation creates its own heap/owner and collaborator roots.
// Its subqueries and retained observers stay in that same planning domain;
// observer roots/leases keep it alive after compile returns and have no close
// authority. Independent compilations never queue behind one application heap.
// Advanced composition may explicitly supply one Host and its collaborator
// roots; those compilations deliberately use the supplied domain.
struct NativeReadPlanningRoots {
    execution::PlanningRoot<const catalyst::CatalogManager> catalog;
    execution::PlanningRoot<const catalyst::HintErrorHandler> hints;
    execution::PlanningRoot<const sql::ExperimentalMethods> experimental;
    execution::PlanningRoot<const NativeReadAnalysisDiagnostics> diagnostics;
};
// This value is local to the configuration callback's owner frame. The callback
// itself runs once, is destroyed there and is never retained in a GC field.
struct NativeReadPlanningConfiguration {
    NativeReadSessionOptions session;
    NativeFixedSplitProvider split;
    // Explicit single/serial Hash source mode for this compilation. The default native Result action stays
    // unchanged; unsupported source shapes reject without native fallback.
    bool source_coalesced_aqe = false;
    // Production admission for lowering-authenticated Shuffle graphs.
    // Spark rules select read groups; native candidate installation stays fenced.
    // Ineligible reads retain their ordinary Result action; explicit source
    // mode above continues to reject unsupported shapes.
    bool source_single_hash_aqe = false;
    // Optional external composition for the admitted source Hash action.
    // Consumed during compilation on the planning owner.
    NativeAdaptiveRevisionDriverDecorator decorate_source_revision;
    // Materialize source Exchanges before sampling the AQE-selected Range child.
    bool source_preparation_aqe = false;
    // Internal application entry for an explicitly selected, already bound
    // read. The optional value is its cache display name, which may be empty.
    std::optional<std::string> register_disk_cache;
    NativeFixedPartitionCatalog fixed_partition_values;
    FixedCostCatalog fixed_costs = {};
};
class NativeReadPlanningApplication final {
public:
    using Configure = std::function<NativeReadPlanningConfiguration(execution::PlanningOwnerAccess &)>;
    NativeReadPlanningApplication(std::shared_ptr<NativePlanningRuntime>, std::shared_ptr<NativeSparkContext>);
    NativeReadPlanningApplication(std::shared_ptr<NativePlanningRuntime>, std::shared_ptr<NativeSparkContext>,
        std::shared_ptr<execution::PlanningHeapHost>, NativeReadPlanningRoots);
    NativeReadCompilationResult compile(const NativeQuery &, TableCatalog fixed,
        std::shared_ptr<sql::internal::SQLConf>, Configure,
        physical::PlanIdentity, physical::SessionId, const PlanningCheck &,
        // Layout identity/types are fixed; nullable is widened to the actual physical output.
        const std::optional<StorageSchema> &storage_output_schema = {}, PlanningJobExecutor *jobs = nullptr,
        bool table_write = false, bool bypass_cache = false) const;
    // Necessary conditions available without a query tree. Never consumes a
    // selector or grants admission, authorization or a read lease.
    bool fragment_policy_allows(uint32_t partitions, const NativePlanningOptions &,
        const PartitionFileSelectors &) const;
    // Controlled same-build handoff only. The caller owns the authorized
    // read throughout. Only a pre-capture decline can use the wire adapter.
    std::shared_ptr<const BoundProjectionRead> try_capture_projection(duckdb::LogicalOperator &, const std::string &environment,
        const DuckDBProjection &, const BoundRelation &, const LogicalSchema &output,
        const TableCatalog &, uint32_t partitions, const NativePlanningOptions &, const PartitionFileSelectors &) const;
    static std::shared_ptr<const BoundProjectionRead> import_projection(const VerifiedProjection &);
    CompiledQuery compile_projection_job(const BoundProjectionRead &, const ProjectionSources &, uint32_t partitions,
        const PlanningCheck &, const NativePlanningOptions & = {}, const PartitionFileSelectors & = {},
        ProjectionColumns *statistics = nullptr) const;
    // Candidate selection checks the request and pins. Only the bound DuckDB
    // plan can admit a single-table projection before optimization. The caller
    // owns authorization, request purpose and the read scope. No Job is run.
    bool is_fragment_candidate(const NativeQuery &, const TableCatalog &, uint32_t partitions,
        const NativePlanningOptions &, const PartitionFileSelectors &) const;
    // Isolated entry for an already authorized, pinned projection, grouping or equi-join.
    // Caller retains the read scope. No route selection or cache fallback.
    CompiledQuery compile_fragment_job(const NativeQuery &, const TableCatalog &, uint32_t partitions,
        const PlanningCheck &, bool count_output_rows = false, const NativePlanningOptions &options = {}) const;
    CompiledQuery compile_ndv(const TableDefinition &, size_t ordinal, const PlanningCheck &) const;
    bool has_shared_planning_owner() const { return bool(planning_heap_); }
private:
    friend class ScopedQueryCompiler;
    bool fragment_rules_allow(const NativeQuery &, uint32_t partitions, const NativePlanningOptions &,
        const PartitionFileSelectors &) const;
    std::optional<CompiledQuery> try_compile_scoped_fragment(const native_query_detail::CheckedRead &, const TableCatalog &,
        uint32_t partitions, const NativePlanningOptions &, const PartitionFileSelectors &, const PlanningCheck &) const;
    std::optional<CompiledQuery> compile_fragment_candidate(const native_query_detail::CheckedRead &, const TableCatalog &,
        uint32_t partitions, const PlanningCheck &, bool count_output_rows, const NativePlanningOptions &) const;
    CompiledQuery finish_fragment_job(ExecutionPlan, FragmentReadProof, const fragment_job_detail::ReadContract &,
        uint32_t partitions, const PlanningCheck &, const NativePlanningOptions &, std::optional<int64_t> counter) const;
    // Only the scoped compiler has the current authorization and fixed input
    // proof. General callers cannot attach a previously compiled definition.
    NativeReadCompilationResult compile_with_recipe(const native_query_detail::CheckedRead &, TableCatalog,
        std::shared_ptr<sql::internal::SQLConf>, Configure, physical::PlanIdentity,
        physical::SessionId, const PlanningCheck &, const std::optional<StorageSchema> &,
        PlanningJobExecutor *, bool table_write, bool bypass_cache, const NativeResultRecipe *,
        std::optional<size_t> ndv_ordinal = {}) const;
    // Present only for explicit advanced composition. The default application
    // owns native services, never a process-wide managed planning domain.
    const std::shared_ptr<execution::PlanningHeapHost> planning_heap_;
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    const std::shared_ptr<NativeSparkContext> context_;
    const NativePlanningServicesAttachment planning_services_;
    NativeReadPlanningRoots roots_;
    const std::shared_ptr<native_preparation_detail::ResultReaderPool> reader_pool_;
};
struct NativeReadQueryPreparation {
    std::shared_ptr<sql::internal::SQLConf> conf;
    NativeReadPlanningApplication::Configure configure;
    physical::PlanIdentity identity;
    physical::SessionId session;
};
namespace native_preparation_detail {
physical::SourceDomainSplitProvider fragment_split_provider(const NativePlanningOptions &, uint32_t);
// A transferred LP has no NativeQuery to validate. All reads still report
// the same configured policy, once per selected planning route.
void trace_read_policy(const NativePlanningOptions &, bool exchange_reuse_enabled);
// Only the standard route materializes SQLConf, its callback and planning IDs.
native_query_detail::CheckedRead check_read_request(const NativeQuery &, uint32_t partitions, const NativePlanningOptions &,
    bool exchange_reuse_enabled);
NativeReadQueryPreparation prepare_standard_read(uint32_t partitions, const NativePlanningOptions &,
    bool aqe_enabled, bool coalesce_enabled, bool exchange_reuse_enabled, bool dpp_reuse_broadcast_only);
}
NativeReadQueryPreparation prepare_native_read_query(
    const NativeQuery &, uint32_t partitions, const NativePlanningOptions &,
    bool aqe_enabled, bool coalesce_enabled, bool exchange_reuse_enabled, bool dpp_reuse_broadcast_only = true);
} // namespace lemo
