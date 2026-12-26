#include "lemo/execution/datasources/v2/delete_from_table_exec.hpp"
#include "lemo/catalyst/catalog/supports_delete_v2.hpp"
#include "../../catalyst/tests/cache_description_fixture.hpp"
#include "lemo/execution/columnar/in_memory_table_scan_exec.hpp"
#include "lemo/native_planning/catalyst_optimizer_settings.hpp"
#include "lemo/native_planning/catalyst_local_relation.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/execution/datasources/v2/set_catalog_and_namespace_exec.hpp"
#include "lemo/execution/datasources/v2/drop_table_exec.hpp"
#include "lemo/execution/datasources/v2/replace_table_exec.hpp"
#include "lemo/catalyst/plans/logical/v2_create_table_commands.hpp"
#include "lemo/catalyst/current_user_context.hpp"
#include "lemo/execution/datasources/v2/refresh_table_exec.hpp"
#include "lemo/execution/columnar/in_memory_relation.hpp"
#include "lemo/execution/datasources/v2/write_to_data_source_v2.hpp"
#include "lemo/execution/datasources/v2/rename_table_exec.hpp"
#include "lemo/catalyst/plans/logical/v2_catalog_commands.hpp"
#include "lemo/execution/cache_manager.hpp"
#include "lemo/catalyst/plans/logical/range.hpp"
#include "../../integration/src/native_disk_cache_runtime.hpp"
#include "lemo/execution/datasources/v2/data_source_v2_strategy.hpp"
#include "lemo/execution/datasources/v2/show_functions_exec.hpp"
#include "lemo/catalyst/plans/logical/v2_show_commands.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/plans/logical/v2_write_commands.hpp"
#include "lemo/catalyst/catalog/supports_write.hpp"
#include "gtest_runner.hpp"
#include "lemo/catalyst/plans/logical/v2_control_commands.hpp"
#include "lemo/cli/metadata_view_command_host.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/catalyst/analysis/unresolved_catalog_relations.hpp"
#include "lemo/execution/command/executed_command_exec.hpp"
#include "lemo/execution/command_result.hpp"
#include "lemo/execution/command/resolve_view_commands.hpp"
#include "lemo/execution/command/catalog_control_descriptions.hpp"
#include "lemo/execution/command/database_descriptions.hpp"
#include "lemo/execution/command/resolve_describe_function.hpp"
#include "lemo/execution/sql_execution_rdd.hpp"
#include "lemo/execution/basic_physical_operators.hpp"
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
#include "lemo/cli/native_read_session.hpp"
#include "lemo/execution/adaptive/aqe_optimizer.hpp"
#include "lemo/execution/adaptive/adaptive_rules_holder.hpp"
#include "native_query_services_fixture.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/execution/exchange/shuffle_exchange_exec.hpp"
#include "lemo/execution/exchange/validate_requirements.hpp"
#include "lemo/execution/joins/shuffled_join.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/analyzer.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/plans/logical/local_relation.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/binary_comparison.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/table/parquet.hpp"
#include "lemo/storage/storage.hpp"
#include "lemo/executor/executor.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "../../rdd/tests/context_fixture.hpp"
#include "../../catalyst/tests/planner_conf_fixture.hpp"
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <thread>
namespace {
using namespace lemo;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
namespace fs = std::filesystem;
using LP = c::LogicalPlan::Ptr;
template<class T> using Borrow = e::PlanningBorrow<const T>;
template<class T, class... Args> Borrow<T> make(Args &&...args) {
    auto access = e::CurrentAccess::get(); return c::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}

void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("NativeReadSession required refusal was not preserved");
}
struct Directory {
    fs::path path; bool success = false;
    Directory() {
        auto pattern = (fs::temp_directory_path()/"lemo-native-rdd-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("native RDD fixture directory"); path = pattern;
    }
    ~Directory() {
        if (success) { std::error_code error; fs::remove_all(path,error); }
        else std::cerr << "native RDD fixture retained: " << path << '\n';
    }
};
class Context : public TaskContextImpl {
public:
    Context(int32_t partition, int32_t count) : TaskContextImpl(1,0,partition,700+partition,0,count,{},
        std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override { throw std::logic_error("no fixture metrics service"); }
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override { throw std::logic_error("no fixture accumulator service"); }
};
using Trace = test::native_query::Trace;
using Services = test::native_query::Services;
class Hints final : public c::HintErrorHandler {
    friend struct c::NodeFactory<Hints>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Hints(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) const override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) const override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) const override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) const override { throw std::logic_error("unexpected hint"); }
};
using Rows = std::vector<std::string>;
Rows drain(const std::shared_ptr<Iterator<d::DataChunk>> &iterator) {
    Rows rows;
    while (iterator->has_next()) {
        check(iterator->has_next(), "native prepared-value protocol lost a batch");
        auto chunk = iterator->next();
        for (d::idx_t row=0;row<chunk->size();++row) {
            std::string result;
            for (d::idx_t col=0;col<chunk->ColumnCount();++col) {
                if (col) result += '|'; const auto value=chunk->GetValue(col,row);
                result += value.IsNull()?"NULL":value.ToString();
            }
            rows.push_back(std::move(result));
        }
    }
    std::sort(rows.begin(),rows.end()); return rows;
}
// Explicit metadata fixtures: no default database, namespace, View lookup or
// builtin registry is fabricated. The test fails if bound read requests one.
class Catalog final : public c::SessionCatalog {
    friend struct c::NodeFactory<Catalog>;
    struct GCArgs { BaseGCArgs base; bool knows_temp_views; };
    static GCArgs prepare(e::PlanningOwnerAccess &access, bool knows_temp_views = false,
            Borrow<c::FunctionRegistry> scalars = {}, Borrow<c::FunctionRegistry> builtins = {},
            Borrow<c::TableFunctionRegistry> tables = {}, Borrow<c::TableFunctionRegistry> builtin_tables = {}) {
        return {prepare_base(access, scalars, builtins, tables, builtin_tables), knows_temp_views};
    }
public:
    Catalog(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : SessionCatalog(access, std::move(args.base)), knows_temp_views_(args.knows_temp_views) {}
    std::optional<Borrow<c::TemporaryViewRelation>> get_raw_local_or_global_temp_view(
            const std::vector<std::string> &name) const override {
        if (knows_temp_views_) return {};
        return SessionCatalog::get_raw_local_or_global_temp_view(name);
    }
    mutable int namespace_calls = 0;
    std::string get_current_database() const override { ++namespace_calls; throw c::UnsupportedAnalysisPath("fixture has no namespace"); }
    void set_current_database(const std::string &) const override { throw c::UnsupportedAnalysisPath("fixture has no namespace mutation"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) const override {
        throw c::UnsupportedAnalysisPath("fixture has no namespace mutation");
    }
private:
    const bool knows_temp_views_;
};
class Plugin final : public c::CatalogPlugin {
    friend struct c::NodeFactory<Plugin>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Plugin(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw c::UnsupportedMetadataOperation("fixture plugin is not initialized by read"); }
    std::string name() const override { return "spark_catalog"; }
    std::vector<std::string> default_namespace() const override { throw c::UnsupportedMetadataOperation("fixture has no default namespace"); }
};
class Diagnostics final : public NativeReadAnalysisDiagnostics {
    friend struct c::NodeFactory<Diagnostics>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    Diagnostics(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : NativeReadAnalysisDiagnostics(access) {}
    mutable int calls = 0;
    mutable int64_t query_id = -1;
    mutable bool fail = false;
    c::PlanningFailure::Ptr error() const { return e::CurrentAccess::get().local(error_); }
    NativeReadSession::Ptr observed_session() const { return e::CurrentAccess::get().local(session_); }
    std::shared_ptr<sql::internal::SQLConf> observed_conf() const { return conf_ ? conf_->get().get() : nullptr; }
    void analysis_error(e::QueryExecution::Ptr query, c::PlanningFailure::Ptr value) const override {
        auto access = e::CurrentAccess::get();
        ++calls; query_id = query->id(); error_ = access.member(value);
        session_ = access.member(NativeReadSession::active_session());
        conf_ = c::qualify_native(c::NativeSQLConfLease::acquire(sql::internal::SQLConf::get()));
        if (fail) throw std::runtime_error("actual diagnostic owner failure");
    }
    void Trace(cppgc::Visitor *visitor) const override {
        NativeReadAnalysisDiagnostics::Trace(visitor); visitor->Trace(error_); visitor->Trace(session_);
    }
private:
    mutable cppgc::Member<const c::PlanningFailure> error_;
    mutable cppgc::Member<const NativeReadSession> session_;
    mutable std::optional<c::QualifiedNative<c::NativeSQLConfLease>> conf_;
};

void configure(const std::shared_ptr<sql::internal::SQLConf> &conf) {
    std::string excluded;
    for (const auto *name : {"OptimizeRand", "ReorderAssociativeOperator", "EliminateSerialization",
            "UnwrapCastInBinaryComparison", "OptimizeCsvJsonExprs", "NullPropagation", "PushFoldableIntoBranches"}) {
        if (!excluded.empty()) excluded += ',';
        excluded += std::string("org.apache.spark.sql.catalyst.optimizer.") + name;
    }
    conf->set_conf_string("spark.sql.optimizer.excludedRules", excluded);
}
struct Owner {
    d::DuckDB database{nullptr};
    NativeReadConnectionAttachment connection = NativeReadConnectionAttachment::create(std::make_unique<d::Connection>(database));
    Borrow<Catalog> catalog = make<Catalog>();
    Borrow<c::CatalogManager> manager = make<c::CatalogManager>(make<Plugin>(), catalog);
    Borrow<Hints> hints = make<Hints>();
    c::NativeSQLConfLease conf_lease = c::NativeSQLConfLease::create();
    std::shared_ptr<sql::internal::SQLConf> conf = conf_lease.get();
    Borrow<sql::ExperimentalMethods> extensions = make<sql::ExperimentalMethods>();
    std::shared_ptr<Services> tasks;
    std::shared_ptr<Trace> trace;
    Borrow<Diagnostics> diagnostics = make<Diagnostics>();
    Borrow<NativeSparkPlanRDDBackend> backend;
    explicit Owner(const fs::path &root) : tasks(Services::create(root)), trace(tasks->trace()),
        backend(make<NativeSparkPlanRDDBackend>(NativePlanningServicesAttachment::from(c::qualify_native(tasks)))) { configure(conf); }
    NativeReadSession::Ptr session(NativeReadCachePolicy policy = NativeReadCachePolicy::DisabledRegistration,
            Borrow<e::adaptive::AdaptiveRulesHolder> adaptive_rules = {}) {
        auto access = e::CurrentAccess::get();
        NativeReadSessionOptions options;
        options.planner.join_selection.join_selection.num_shuffle_partitions = 2;
        options.adaptive_rules = adaptive_rules;
        return NativeReadSession::create(access, connection, manager, hints, conf_lease, extensions, backend, diagnostics, policy, options);
    }
};
class SplitCounter final : public e::PlanningHeapObject {
    friend struct c::NodeFactory<SplitCounter>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    SplitCounter(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    mutable int value = 0;
};
LP fixed_relation(const std::string &name, const TableDefinition &fixed, Borrow<SplitCounter> splits) {
    auto access = e::CurrentAccess::get();
    BoundRelation descriptor{9, name, "o", fixed};
    descriptor.definition.files.clear(); descriptor.definition.object_uris.clear();
    descriptor.definition.file_statistics.clear(); descriptor.definition.file_row_groups.clear();
    using Capture = std::tuple<Borrow<SplitCounter>>;
    auto split = NativeFixedSplitProvider::make(access, Capture{splits},
        [](e::PlanningOwnerAccess &, const Capture &capture, physical::SourcePartitionDomain domain) {
            ++std::get<0>(capture)->value; auto parts = physical::fixed_source_domain_partitions(domain);
            for (auto &part : parts) part.id = 70 + part.id*9;
            return parts;
        });
    auto provider = make_native_fixed_read_builder(access, {{name, fixed}}, split);
    auto table = make<NativeQueryTable>(descriptor, provider);
    return c::DataSourceRelation::create(access, table);
}

LP input(const TableDefinition &fixed, Borrow<SplitCounter> splits) {
    auto source = fixed_relation("orders", fixed, splits);
    auto columns = source->output();
    auto filter = make<c::Filter>(make<c::IsNotNull>(columns[0]), source);
    return make<c::Project>(c::Project::ProjectList{
        make<c::Alias>(columns[1],"duplicate"), make<c::Alias>(columns[0],"duplicate"),
        make<c::Alias>(columns[0],"duplicate")}, filter);
}

class AdaptiveRuntimeRule final : public c::Rule<c::LogicalPlan> {
    struct GCArgs {};
    friend struct c::NodeFactory<AdaptiveRuntimeRule>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    AdaptiveRuntimeRule(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Rule(access, "session.fixture.RuntimeRule") {}
    Ptr apply(const Ptr &plan) const override { ++calls; return plan; }
    mutable int calls = 0;
};
// SessionStateBuilder's extension slots retain managed rules/check captures;
// callbacks still execute inside the real Analyzer's mandatory native proof.
std::atomic<int> live_extension_traces{0};
class AnalyzerExtensionTrace final : public e::PlanningHeapObject {
    friend struct c::NodeFactory<AnalyzerExtensionTrace>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    AnalyzerExtensionTrace(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {
        ++live_extension_traces;
    }
    ~AnalyzerExtensionTrace() override { --live_extension_traces; }
    mutable std::vector<int> events;
    mutable int fail_at = -1;
    mutable bool unsupported_output = false;
    void record(int event) const {
        const auto session = NativeReadSession::active_session();
        check(session && session->sql_conf() == sql::internal::SQLConf::get(),
            "Analyzer extensions require the actual query Session and SQLConf");
        events.push_back(event);
        if (event == fail_at)
            throw c::AnalysisException("SESSION_EXTENSION", "42000", {}, {}, "actual Analyzer extension failure");
    }
};
class AnalyzerExtensionRule final : public c::Rule<c::LogicalPlan> {
    friend struct c::NodeFactory<AnalyzerExtensionRule>;
    using GCArgs = std::tuple<cppgc::Member<const AnalyzerExtensionTrace>, int>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, Borrow<AnalyzerExtensionTrace> trace, int event) {
        return {access.member(trace), event};
    }
public:
    AnalyzerExtensionRule(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, "session.fixture.AnalyzerExtensionRule"), fields_(std::move(args)) {}
    Ptr apply(const Ptr &plan) const override {
        auto access = e::CurrentAccess::get();
        const auto trace = access.local(fields_.get<0>());
        trace->record(fields_.get<1>());
        if (trace->unsupported_output && fields_.get<1>() == 20) {
            trace->unsupported_output = false;
            return make<c::Distinct>(plan);
        }
        return plan;
    }
    Borrow<AnalyzerExtensionTrace> trace() const {
        auto access = e::CurrentAccess::get(); return access.local(fields_.get<0>());
    }
    void Trace(cppgc::Visitor *visitor) const override { Rule::Trace(visitor); fields_.Trace(visitor); }
private:
    c::PlanningFields<cppgc::Member<const AnalyzerExtensionTrace>, int> fields_;
};
class ViewHostFixture final : public e::command::ViewCommandHost {
    struct GCArgs {};
    friend struct c::NodeFactory<ViewHostFixture>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    ViewHostFixture(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : ViewCommandHost(access) {}
    void create_view(const e::command::CreateViewCommand &command) const override {
        check(command.is_analyzed() && command.plan()->resolved(), "view fixture requires an analyzed definition");
        ++creates;
    }
    void alter_view_as(const e::command::AlterViewAsCommand &) const override {
        throw std::logic_error("fixture only executes CREATE VIEW");
    }
    mutable int creates = 0;
};
NativeReadSessionOptions analyzer_extension_options(Borrow<AnalyzerExtensionTrace> trace) {
    auto access = e::CurrentAccess::get();
    NativeReadSessionOptions options;
    options.hint_resolution_rules = {make<AnalyzerExtensionRule>(trace, 10), make<AnalyzerExtensionRule>(trace, 11)};
    options.resolution_rules = {make<AnalyzerExtensionRule>(trace, 20), make<AnalyzerExtensionRule>(trace, 21)};
    options.post_hoc_resolution_rules = {make<AnalyzerExtensionRule>(trace, 30), make<AnalyzerExtensionRule>(trace, 31)};
    using Capture = std::tuple<Borrow<AnalyzerExtensionTrace>, int>;
    for (int event : {40, 41})
        options.extended_check_rules.push_back(c::CheckAnalysis::ExtendedCheck::make(access, Capture{trace, event},
            [](e::PlanningOwnerAccess &, const Capture &captured, const LP &) {
                std::get<0>(captured)->record(std::get<1>(captured));
            }));
    return options;
}
void check_analyzer_extension_order(const std::vector<int> &events) {
    size_t offset = 0;
    // Testing mode may repeat a Once batch to verify idempotence. Preserve
    // its real behavior while requiring source phase and registration order.
    for (int first : {10, 20, 30, 40}) {
        const auto begin = offset;
        while (offset < events.size() && events[offset] / 10 == first / 10) {
            check(offset + 1 < events.size() && events[offset] == first && events[offset + 1] == first + 1,
                "Analyzer extension registration order changed");
            offset += 2;
        }
        check(offset > begin, "real Analyzer skipped a supplied extension phase");
    }
    check(offset == events.size(), "Analyzer extensions ran outside their source batch order");
}
class RefreshCacheHost final : public e::CacheManagerHost {
    using GCArgs = std::tuple<>;
    friend struct c::NodeFactory<RefreshCacheHost>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    RefreshCacheHost(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : CacheManagerHost(access) {}
    e::QualifiedCachePath qualify_path(SessionPtr session, const std::string &path) const override {
        check(session == e::QueryExecutionSession::active_session() && path == "/cache path",
            "native REFRESH supplies the active session and original path");
        ++calls;
        return {"fixture-filesystem", {"cache path"}};
    }
    mutable int calls = 0;
};

class FunctionPlugin final : public c::CatalogPlugin, public c::FunctionCatalog {
    friend struct c::NodeFactory<FunctionPlugin>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    FunctionPlugin(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override {}
    std::string name() const override { return "spark_catalog"; }
    std::vector<std::shared_ptr<const c::Identifier>> list_functions(const Rows &ns) const override {
        ++listings;
        if (fail_listing) throw std::runtime_error("function catalog unavailable");
        check(ns == Rows{"db"}, "SHOW FUNCTIONS forwards the resolved namespace");
        return {c::Identifier::of(ns, "zeta"), c::Identifier::of(ns, "persist.fn"),
            c::Identifier::of(ns, "zeta")};
    }
    Borrow<c::UnboundFunction> load_function(const c::Identifier &) const override {
        throw std::logic_error("listing must not load a function");
    }
    void Trace(cppgc::Visitor *visitor) const override {
        CatalogPlugin::Trace(visitor);
        FunctionCatalog::Trace(visitor);
    }
    mutable int listings = 0;
    mutable bool fail_listing = false;
};

void show_functions_contract(const Directory &directory) {
    Owner owner(directory.path/"show-functions");
    auto access = e::CurrentAccess::get();
    const auto scalars = make<c::SimpleFunctionRegistry>();
    const auto builtins = make<c::SimpleFunctionRegistry>();
    const auto tables = make<c::SimpleTableFunctionRegistry>();
    const auto builtin_tables = make<c::SimpleTableFunctionRegistry>();
    const auto plugin = make<FunctionPlugin>();
    const auto registry = make<Catalog>(false, scalars, builtins, tables, builtin_tables);
    const auto manager = make<c::CatalogManager>(plugin, registry);
    const auto create = [&](bool enabled) {
        NativeReadSessionOptions options;
        options.catalog_commands = enabled;
        return NativeReadSession::create(access, owner.connection, manager, owner.hints, owner.conf_lease,
            owner.extensions, owner.backend, owner.diagnostics, NativeReadCachePolicy::DisabledRegistration, options);
    };
    const auto session = create(true);
    const auto info = make<c::ExpressionInfo>(std::optional<std::string>{"example.Function"}, std::string{"example"});
    using ScalarBuilder = c::PlanningClosure<c::Expression::Ptr(const c::Expression::Children &)>;
    const auto scalar = make<c::FunctionRegistry::Builder>("fixture",
        ScalarBuilder::make(access, std::tuple<>{},
            [](e::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Children &) -> c::Expression::Ptr {
                throw std::logic_error("listing must not bind scalar functions");
            }));
    using TableBuilder = c::PlanningClosure<LP(const c::Expression::Children &)>;
    const auto table = make<c::TableFunctionRegistry::Builder>("fixture",
        TableBuilder::make(access, std::tuple<>{},
            [](e::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Children &) -> LP {
                throw std::logic_error("listing must not bind table functions");
            }));
    builtins->register_function(c::FunctionIdentifier("abs"), info, scalar);
    builtin_tables->register_function(c::FunctionIdentifier("range"), info, table);
    scalars->register_function(c::FunctionIdentifier("abs"), info, scalar);
    scalars->register_function(c::FunctionIdentifier("temp"), info, scalar);
    scalars->register_function(c::FunctionIdentifier("other", "db"), info, scalar);
    tables->register_function(c::FunctionIdentifier("tvf"), info, table);
    tables->register_function(c::FunctionIdentifier("temp"), info, table);
    const auto listing = [](bool user, bool system, std::optional<std::string> pattern) {
        return make<c::ShowFunctions>(make<c::UnresolvedNamespace>(Rows{"spark_catalog", "db"}),
            user, system, std::move(pattern));
    };
    const auto verify = [](e::CollectedPlanResult::Ptr result, const Rows &expected) {
        check(result->types().size() == 1 && result->row_count() == expected.size(), "function result shape");
        auto cursor = result->to_iterator();
        Rows names;
        while (cursor->has_next()) {
            const auto batch = cursor->next();
            for (d::idx_t i = 0; i < batch->size(); ++i) names.push_back(batch->GetValue(0, i).ToString());
        }
        cursor->close();
        check(names == expected, "SHOW FUNCTIONS must return exact, sorted, distinct names");
    };
    rejects<c::UnsupportedAnalysisPath>([&] { (void)create(false)->execute_plan(listing(true, true, {}))->analyzed(); });
    const auto foreign = make<c::ResolvedNamespace>(make<FunctionPlugin>(), Rows{"db"});
    rejects<c::UnsupportedAnalysisPath>([&] {
        (void)session->execute_plan(make<c::ShowFunctions>(foreign, true, true, std::nullopt))->analyzed();
    });
    const auto system = session->execute_plan(listing(false, true, " ABS|ra*|<>|[ "));
    verify(system->executed_plan()->execute_collect(), {"<>", "abs", "range"});
    check(plugin->listings == 0, "SYSTEM does not list persistent functions");
    const auto user = session->execute_plan(listing(true, false, {}));
    const auto analyzed = access.cast<const c::ShowFunctions>(user->analyzed());
    check(analyzed && analyzed->output().front()->name() == "function" && plugin->listings == 0,
        "resolution keeps the function column and defers listing");
    verify(user->executed_plan()->execute_collect(), {"spark_catalog.db.`persist.fn`", "spark_catalog.db.zeta", "temp", "tvf"});
    const auto completed = access.cast<const c::CommandResult>(user->command_executed());
    check(completed && plugin->listings == 1, "eager execution lists the namespace once");
    rejects<c::UnsupportedOptimizerPath>([&] { create(true)->check_for_batch(completed); });
    const auto forged = make<c::CommandResult>(completed->output(), completed->command_logical_plan(),
        completed->command_physical_plan(), e::CollectedPlanResult::empty(completed->output()));
    rejects<c::UnsupportedOptimizerPath>([&] { session->check_for_batch(forged); });

    const auto all = session->execute_plan(listing(true, true, "a*|t*|PERSIST*|temp"));
    verify(all->executed_plan()->execute_collect(), {"abs", "spark_catalog.db.`persist.fn`", "temp", "tvf"});
    verify(session->execute_plan(listing(true, false, "spark_catalog*"))->executed_plan()->execute_collect(), {});
    const auto physical = access.cast<const e::datasources::v2::ShowFunctionsExec>(completed->command_physical_plan());
    check(physical && physical->execute_collect() == completed->rows(), "V2 reuses the completed native result");
    const auto retry = access.cast<const e::datasources::v2::ShowFunctionsExec>(physical->clone());
    plugin->fail_listing = true;
    const auto attempts = plugin->listings;
    rejects<std::runtime_error>([&] { (void)retry->execute_collect(); });
    plugin->fail_listing = false;
    verify(retry->execute_collect(), {"spark_catalog.db.`persist.fn`", "spark_catalog.db.zeta", "temp", "tvf"});
    check(plugin->listings == attempts + 2, "a failed listing does not publish a result");
}

void analyzer_session_extensions(const Directory &directory) {
    Owner owner(directory.path/"analyzer-extensions");
    auto access = e::CurrentAccess::get();
    const auto create = [&](NativeReadSessionOptions options) {
        return NativeReadSession::create(access, owner.connection, owner.manager, owner.hints, owner.conf_lease,
            owner.extensions, owner.backend, owner.diagnostics, NativeReadCachePolicy::DisabledRegistration, std::move(options));
    };
    auto plain = owner.session();
    check(plain->analyzer()->extended_resolution_rules().empty() && plain->analyzer()->hint_resolution_rules().empty() &&
        plain->analyzer()->post_hoc_resolution_rules().empty() && plain->analyzer()->extended_check_rules().empty(),
        "default Session must not invent Analyzer extensions");
    NativeReadSessionOptions catalog_options;
    catalog_options.catalog_commands = true;
    const auto catalog_session = create(catalog_options);
    const auto show_catalogs = make<e::command::ShowCatalogsCommand>(std::optional<std::string>{});
    rejects<c::UnsupportedAnalysisPath>([&] { (void)plain->execute_plan(show_catalogs)->analyzed(); });
    const auto catalog_query = catalog_session->execute_plan(show_catalogs);
    const auto analyzed_catalogs = catalog_query->analyzed();
    const auto unexecuted_catalogs = make<e::command::ExecutedCommandExec>(access.cast<const c::Command>(analyzed_catalogs), catalog_session);
    const auto forged_catalogs = make<c::CommandResult>(analyzed_catalogs->output(), analyzed_catalogs, unexecuted_catalogs,
        e::CollectedPlanResult::empty(analyzed_catalogs->output()));
    rejects<c::UnsupportedOptimizerPath>([&] { catalog_session->check_for_batch(forged_catalogs); });
    const auto catalog_result = catalog_query->executed_plan()->execute_collect();
    check(catalog_result->row_count() == 1 && catalog_result->types().size() == 1,
        "native catalog command publishes the single registered session catalog");
    const auto completed_catalogs = access.cast<const c::CommandResult>(catalog_query->command_executed());
    check(bool(completed_catalogs), "native catalog command returns a completed CommandResult");
    const auto other_catalog_session = create(catalog_options);
    rejects<c::UnsupportedOptimizerPath>([&] { other_catalog_session->check_for_batch(completed_catalogs); });

    const auto info = make<c::ExpressionInfo>(std::optional<std::string>{"example.Function"}, std::string{"example"});
    const auto function = make<c::V1Function>(info);
    const auto target = make<c::ResolvedNonPersistentFunc>("example", function);
    const auto describe = make<c::DescribeFunction>(target, true);
    check(describe->output().empty(), "V2 function description starts without output");
    const auto describe_query = catalog_session->execute_plan(describe);
    const auto analyzed_description = access.cast<const e::command::DescribeFunctionCommand>(describe_query->analyzed());
    check(analyzed_description && analyzed_description->info() == info &&
        analyzed_description->output().size() == 1 && analyzed_description->output()[0]->name() == "function_desc",
        "the Analyzer installs the legacy function metadata and output");
    const auto described = describe_query->executed_plan()->execute_collect();
    check(described->row_count() == 4 && described->types().size() == 1,
        "the native command result uses the analyzed description output");

    const auto scalars = make<c::SimpleFunctionRegistry>();
    const auto builtins = make<c::SimpleFunctionRegistry>();
    const auto tables = make<c::SimpleTableFunctionRegistry>();
    const auto builtin_tables = make<c::SimpleTableFunctionRegistry>();
    const auto registry_catalog = make<Catalog>(false, scalars, builtins, tables, builtin_tables);
    const auto registry_manager = make<c::CatalogManager>(make<Plugin>(), registry_catalog);
    const auto function_session = NativeReadSession::create(access, owner.connection, registry_manager, owner.hints,
        owner.conf_lease, owner.extensions, owner.backend, owner.diagnostics, NativeReadCachePolicy::DisabledRegistration,
        catalog_options);

    using ScalarBuilder = c::PlanningClosure<c::Expression::Ptr(const c::Expression::Children &)>;
    const auto scalar_builder = make<c::FunctionRegistry::Builder>("fixture",
        ScalarBuilder::make(access, std::tuple<>{},
            [](e::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Children &) -> c::Expression::Ptr {
                throw std::logic_error("temporary function deletion must not bind the scalar");
            }));
    using TableBuilder = c::PlanningClosure<LP(const c::Expression::Children &)>;
    const auto table_builder = make<c::TableFunctionRegistry::Builder>("fixture",
        TableBuilder::make(access, std::tuple<>{},
            [](e::PlanningOwnerAccess &, const std::tuple<> &, const c::Expression::Children &) -> LP {
                throw std::logic_error("temporary function deletion must not bind the table function");
            }));
    const c::FunctionIdentifier temporary("temp_fn"), builtin("builtin_fn"), table("table_fn");
    scalars->register_function(temporary, info, scalar_builder);
    scalars->register_function(builtin, info, scalar_builder);
    builtins->register_function(builtin, info, scalar_builder);
    tables->register_function(table, info, table_builder);

    const auto describe_name = [](const std::string &name) {
        const auto target = make<c::UnresolvedFunctionName>(std::vector<std::string>{name},
            "DESCRIBE FUNCTION", false, std::nullopt);
        return make<c::DescribeFunction>(target, false);
    };
    for (const auto &name : {temporary, table}) {
        const auto query = function_session->execute_plan(describe_name(name.func_name));
        const auto command = access.cast<const e::command::DescribeFunctionCommand>(query->analyzed());
        check(command && command->info() == info && command->output().size() == 1,
            "DESCRIBE FUNCTION resolves names through the configured session registry");
        check(query->executed_plan()->execute_collect()->row_count() == 3,
            "registry metadata reaches the command result without binding the function implementation");
    }
    const auto bound_catalog = make_bound_native_read_catalog(access);
    const auto bound_session = NativeReadSession::create(access, owner.connection, bound_catalog, owner.hints,
        owner.conf_lease, owner.extensions, owner.backend, owner.diagnostics, NativeReadCachePolicy::DisabledRegistration,
        catalog_options);
    const auto operator_query = bound_session->execute_plan(describe_name("CASE"));
    const auto operator_command = access.cast<const e::command::DescribeFunctionCommand>(operator_query->analyzed());
    check(operator_command && operator_command->info()->get_name() == "case" &&
        operator_query->executed_plan()->execute_collect()->row_count() == 2,
        "bound catalog uses existing virtual operator metadata without configured registries");
    const auto sum = bound_session->execute_plan(describe_name("SUM"));
    const auto sum_command = access.cast<const e::command::DescribeFunctionCommand>(sum->analyzed());
    check(sum_command && sum_command->info()->get_name() == "sum" &&
        sum_command->info()->get_usage().find("sum(") != std::string::npos &&
        sum->executed_plan()->execute_collect()->row_count() == 2,
        "bound catalog describes DuckDB aggregate overloads without registering a second implementation");
    rejects<c::AnalysisException>([&] {
        (void)bound_session->execute_plan(describe_name("lemo_missing_function_description"))->analyzed();
    });

    const auto drop = make<e::command::DropFunctionCommand>(temporary, false, true);
    const auto drop_query = function_session->execute_plan(drop);
    (void)drop_query->analyzed();
    check(scalars->function_exists(temporary), "temporary function is still registered during analysis");
    check(drop_query->executed_plan()->execute_collect()->row_count() == 0 && !scalars->function_exists(temporary),
        "native DROP TEMPORARY FUNCTION removes a scalar registration");
    const auto table_drop = make<e::command::DropFunctionCommand>(table, false, true);
    check(function_session->execute_plan(table_drop)->executed_plan()->execute_collect()->row_count() == 0 &&
        !tables->function_exists(table), "native DROP TEMPORARY FUNCTION falls back to the table registry");
    const auto ignored = make<e::command::DropFunctionCommand>(temporary, true, true);
    check(function_session->execute_plan(ignored)->executed_plan()->execute_collect()->row_count() == 0,
        "IF EXISTS tolerates an absent temporary function");
    const auto protected_drop = make<e::command::DropFunctionCommand>(builtin, true, true);
    rejects<c::AnalysisException>([&] { (void)protected_drop->run(function_session); });
    check(scalars->function_exists(builtin) && builtins->function_exists(builtin),
        "IF EXISTS does not allow deleting a built-in function");

    const auto refresh_host = make<RefreshCacheHost>();
    NativeReadSessionOptions refresh_options;
    refresh_options.cache_host = refresh_host;
    const auto disabled_refresh = create(refresh_options);
    const auto enabled_refresh = NativeReadSession::create(access, owner.connection, owner.manager, owner.hints,
        owner.conf_lease, owner.extensions, owner.backend, owner.diagnostics, NativeReadCachePolicy::SharedRegistry,
        refresh_options);
    const auto refresh = make<e::datasources::RefreshResource>("/cache path");
    rejects<c::UnsupportedAnalysisPath>([&] { (void)disabled_refresh->execute_plan(refresh)->analyzed(); });
    const auto refresh_query = enabled_refresh->execute_plan(refresh);
    check(refresh_query->analyzed()->resolved() && refresh_host->calls == 0,
        "native REFRESH analysis must not access the filesystem");
    const auto refresh_result = refresh_query->executed_plan()->execute_collect();
    check(refresh_result->row_count() == 0 && refresh_query->executed_plan()->execute_collect() == refresh_result &&
        refresh_host->calls == 1, "native REFRESH uses the enabled cache host exactly once");
    const auto completed_refresh = access.cast<const c::CommandResult>(refresh_query->command_executed());
    check(bool(completed_refresh), "native REFRESH publishes a completed CommandResult");
    const auto sibling_refresh = NativeReadSession::create(access, owner.connection, owner.manager, owner.hints,
        owner.conf_lease, owner.extensions, owner.backend, owner.diagnostics, NativeReadCachePolicy::SharedRegistry,
        refresh_options);
    rejects<c::UnsupportedOptimizerPath>([&] { sibling_refresh->check_for_batch(completed_refresh); });

    const auto view_host = make<ViewHostFixture>();
    NativeReadSessionOptions view_options;
    view_options.view_host = view_host;
    const auto restored_view_options = NativeReadSessionOptions::read(access, view_options.store(access));
    const auto view_session = create(restored_view_options);
    const auto view_rules = view_session->analyzer()->extended_resolution_rules();
    check(!plain->view_command_host() && view_session->view_command_host() == view_host &&
        view_rules.size() == 1 && access.cast<const e::command::ResolveViewCommands>(view_rules.front()),
        "view host identity survives Session option storage and registers the view resolution rule");
    const auto query_body = make<c::OneRowRelation>();
    const auto view_target = make<c::ResolvedIdentifier>(make<Plugin>(), c::Identifier::of({"db"}, "v"));
    const auto create_view = [&](const LP &body, std::optional<std::string> collation = {}) {
        return make<c::CreateView>(view_target, c::CreateView::UserSpecifiedColumns{}, std::nullopt, std::move(collation),
            c::CreateView::Properties{}, std::optional<std::string>{"SELECT 1"}, body, false, false, c::ViewSchemaMode::Binding);
    };
    const auto declaration = create_view(query_body);
    rejects<c::UnsupportedAnalysisPath>([&] { (void)plain->execute_plan(declaration)->analyzed(); });
    rejects<c::UnsupportedAnalysisPath>([&] {
        (void)view_session->execute_plan(create_view(query_body, "UTF8_LCASE"))->analyzed();
    });
    const auto view_execution = view_session->execute_plan(declaration);
    const auto analyzed_view = access.cast<const e::command::CreateViewCommand>(view_execution->analyzed());
    check(analyzed_view && analyzed_view->is_analyzed() && analyzed_view->plan()->resolved() &&
        analyzed_view->name() == c::TableIdentifier("v", "db", "spark_catalog"),
        "the view-enabled Analyzer lowers and checks CREATE VIEW before any catalog write");
    check(view_host->creates == 0, "analysis does not write the view catalog");
    const auto unexecuted = make<e::command::ExecutedCommandExec>(analyzed_view, view_session);
    const auto forged_result = make<c::CommandResult>(c::LogicalPlan::Attributes{}, analyzed_view, unexecuted,
        e::CollectedPlanResult::empty({}));
    rejects<c::UnsupportedOptimizerPath>([&] { view_session->check_for_batch(forged_result); });
    const auto completed_view = view_execution->executed_plan()->execute_collect();
    check(completed_view && completed_view->row_count() == 0 && completed_view->types().empty() && view_host->creates == 1,
        "the existing eager command execution publishes an empty result through the original Session");
    check(view_execution->executed_plan()->execute_collect()->row_count() == 0 && view_host->creates == 1,
        "collecting the completed view command does not repeat publication");

    rejects<c::UnsupportedAnalysisPath>([&] {
        (void)view_session->execute_plan(create_view(make<c::Distinct>(query_body)))->analyzed();
    });

    const auto foreign_view = make<e::command::AlterViewAsCommand>(
        c::TableIdentifier("v", "db", "other_catalog"), "SELECT 1", query_body, true);
    rejects<c::UnsupportedAnalysisPath>([&] {
        (void)view_session->execute_plan(foreign_view)->analyzed();
    });
    const auto denied_host = make<MetadataViewCommandHost>(Endpoint{"127.0.0.1", 1},
        MetadataViewCommandHost::Authorize::make(access, std::tuple<>{},
            [](e::PlanningOwnerAccess &, const std::tuple<> &, const c::TableIdentifier &name,
                    ViewWriteIntent intent) -> AuthorizedViewWrite {
                check(name == c::TableIdentifier("v", "db", "spark_catalog") && intent == ViewWriteIntent::Create,
                    "view authorization receives its analyzed identity and write intent");
                throw MetadataError(MetadataErrorCode::PermissionDenied, "view write denied by fixture");
            }));
    try {
        denied_host->create_view(*analyzed_view);
        throw std::runtime_error("unauthorized view reached metadata");
    } catch (const MetadataError &error) {
        check(error.code == MetadataErrorCode::PermissionDenied, "authorization must fail before catalog I/O");
    }
    const auto denied_lookup = make_metadata_view_lookup(access, Endpoint{"127.0.0.1", 1},
        AuthorizeViewLookup::make(access, std::tuple<>{},
            [](e::PlanningOwnerAccess &, const std::tuple<> &, const c::TableIdentifier &name) -> MetadataTable {
                check(name == c::TableIdentifier("v", "db", "spark_catalog"), "view read authorizer receives the full identity");
                throw MetadataError(MetadataErrorCode::PermissionDenied, "view read denied by fixture");
            }));
    try {
        (void)denied_lookup(c::TableIdentifier("v", "db", "spark_catalog"));
        throw std::runtime_error("unauthorized view lookup reached metadata");
    } catch (const MetadataError &error) {
        check(error.code == MetadataErrorCode::PermissionDenied, "view read authorization must precede metadata I/O");
    }
    NativeReadSessionOptions alter_options;
    alter_options.view_host = view_host;
    alter_options.persistent_view_lookup = NativeReadSessionOptions::ViewLookup::make(access, std::tuple<>{},
        [](e::PlanningOwnerAccess &, const std::tuple<> &, const c::TableIdentifier &name) -> std::optional<c::CatalogTable> {
            check(name == c::TableIdentifier("v", "db", "spark_catalog"),
                "persistent view lookup uses the resolved catalog, namespace and object");
            return c::CatalogTable(name, c::CatalogTableType::VIEW, c::CatalogStorageFormat{}, c::PlanSchema{},
                {}, {}, {}, "", 0, 0, "", {}, {}, {}, {}, {}, {}, false, true, {}, {});
        });
    const auto view_catalog = make<c::CatalogManager>(make<Plugin>(), make<Catalog>(true));
    const auto alter_session = NativeReadSession::create(access, owner.connection, view_catalog, owner.hints,
        owner.conf_lease, owner.extensions, owner.backend, owner.diagnostics,
        NativeReadCachePolicy::DisabledRegistration, alter_options);
    const auto alter_target = make<c::UnresolvedView>(std::vector<std::string>{"spark_catalog", "db", "v"}, "ALTER VIEW", true);
    const auto alter_declaration = make<c::AlterViewAs>(alter_target, "SELECT 1", query_body);
    const auto analyzed_alter = access.cast<const e::command::AlterViewAsCommand>(
        alter_session->execute_plan(alter_declaration)->analyzed());
    check(analyzed_alter && analyzed_alter->is_analyzed() &&
        analyzed_alter->name() == c::TableIdentifier("v", "db", "spark_catalog"),
        "ALTER VIEW AS is analyzed through the supplied persistent metadata lookup");
    alter_options.persistent_view_lookup = NativeReadSessionOptions::ViewLookup::make(access, std::tuple<>{},
        [](e::PlanningOwnerAccess &, const std::tuple<> &, const c::TableIdentifier &name) -> std::optional<c::CatalogTable> {
            return c::CatalogTable(name, c::CatalogTableType::VIEW, c::CatalogStorageFormat{}, c::PlanSchema{},
                {}, {}, {}, "", 0, 0, "", {}, {}, {}, {}, std::string{"UTF8_LCASE"}, {}, false, true, {}, {});
        });
    const auto collated_alter_session = NativeReadSession::create(access, owner.connection, view_catalog, owner.hints,
        owner.conf_lease, owner.extensions, owner.backend, owner.diagnostics,
        NativeReadCachePolicy::DisabledRegistration, alter_options);
    rejects<c::UnsupportedAnalysisPath>([&] {
        (void)collated_alter_session->execute_plan(alter_declaration)->analyzed();
    });
    auto trace = make<AnalyzerExtensionTrace>();
    auto options = analyzer_extension_options(trace);
    auto restored = NativeReadSessionOptions::read(access, options.store(access));
    check(restored.resolution_rules == options.resolution_rules && restored.hint_resolution_rules == options.hint_resolution_rules &&
        restored.post_hoc_resolution_rules == options.post_hoc_resolution_rules && restored.extended_check_rules.size() == 2,
        "Session options round trip must preserve actual extension identities and checks");
    auto session = create(std::move(restored));
    auto query = session->execute_plan(make<c::OneRowRelation>());
    check(query->analyzed()->analyzed(), "extended Session did not complete real Analyzer analysis");
    check_analyzer_extension_order(trace->events);
    check(plain->analyzer()->extended_resolution_rules().empty(), "Analyzer extensions leaked into an independent Session");
    const auto previous = sql::internal::SQLConf::get();
    for (int failure : {10, 20, 30, 40}) {
        trace->events.clear(); trace->fail_at = failure;
        auto failed = session->execute_plan(make<c::OneRowRelation>());
        for (int attempt = 0; attempt < 2; ++attempt) {
            bool observed = false;
            try { (void)failed->analyzed(); }
            catch (const c::AnalysisException &error) {
                check(error.condition == "SESSION_EXTENSION" && error.sql_state == "42000",
                    "Analyzer extension failure identity changed");
                observed = true;
            }
            check(observed && !NativeReadSession::active_session() && sql::internal::SQLConf::get() == previous,
                "Analyzer extension failure must restore query scope and remain a failure");
        }
        check(trace->events.back() == failure, "Analyzer continued after the failed extension");
    }
    trace->fail_at = -1;
    trace->unsupported_output = true;
    rejects<c::UnsupportedAnalysisPath>([&] { (void)session->execute_plan(make<c::OneRowRelation>())->analyzed(); });
    check(!NativeReadSession::active_session(), "extension qualification failure leaked its Session");
    for (int phase = 0; phase < 4; ++phase) {
        NativeReadSessionOptions invalid;
        if (phase == 0) invalid.resolution_rules.push_back({});
        if (phase == 1) invalid.hint_resolution_rules.push_back({});
        if (phase == 2) invalid.post_hoc_resolution_rules.push_back({});
        if (phase == 3) invalid.extended_check_rules.emplace_back();
        rejects<std::invalid_argument>([&] { (void)create(std::move(invalid)); });
    }
    check(owner.trace->compilations == 0, "Analyzer extension composition must not execute Tasks");
}
void analyzer_extensions_lifetime(const Directory &directory) {
    e::PlanningHeapHost host;
    const auto initial = live_extension_traces.load();
    auto session = host.export_root([&](e::PlanningOwnerAccess &access) {
        auto root = util::ThreadContext::bind_root(); test::initialize_planner_conf();
        Owner owner(directory.path/"retained-analyzer-extensions");
        auto options = analyzer_extension_options(make<AnalyzerExtensionTrace>());
        return NativeReadSession::create(access, owner.connection, owner.manager, owner.hints, owner.conf_lease,
            owner.extensions, owner.backend, owner.diagnostics, NativeReadCachePolicy::DisabledRegistration, std::move(options));
    });
    host.collect();
    check(live_extension_traces == initial + 1, "Session must retain Analyzer rules and check captures across collection");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto root = util::ThreadContext::bind_root(); test::initialize_planner_conf();
        auto retained = access.borrow(session);
        auto query = retained->execute_plan(make<c::OneRowRelation>());
        check(query->analyzed()->analyzed(), "retained Analyzer extensions failed in a new owner frame");
        auto rule = access.cast<const AnalyzerExtensionRule>(retained->analyzer()->extended_resolution_rules().front());
        check_analyzer_extension_order(rule->trace()->events);
    });
    session.reset(); host.collect();
    check(live_extension_traces == initial, "Analyzer extension graph must be collectible after the Session root is released");
    host.close();
}
class CallbackCacheHost final : public e::CacheManagerHost {
    struct GCArgs { cppgc::Member<const e::CacheManagerHost> delegate; };
    friend struct c::NodeFactory<CallbackCacheHost>;
    static GCArgs prepare(e::PlanningOwnerAccess &access, e::CacheManagerHost::Ptr delegate) { return {access.member(delegate)}; }
public:
    CallbackCacheHost(e::PlanningOwnerAccess &access, GCArgs &&args) noexcept : CacheManagerHost(access), delegate_(args.delegate) {}
    Borrow<c::EliminateResolvedHint> hint_extractor() const override {
        return e::CurrentAccess::get().local(delegate_)->hint_extractor();
    }
    bool same_cache_result(LogicalPtr left, LogicalPtr right) const override {
        auto access = e::CurrentAccess::get(); ++comparisons; last_right_ = access.member(right);
        return access.local(delegate_)->same_cache_result(left, right);
    }
    bool is_matched_table_or_view(LogicalPtr candidate, const std::vector<std::string> &name,
            const sql::internal::SQLConf &conf) const override {
        ++name_comparisons; matched_name = name;
        return e::CurrentAccess::get().local(delegate_)->is_matched_table_or_view(candidate, name, conf);
    }
    LogicalPtr last_right() const { return e::CurrentAccess::get().local(last_right_); }
    void reset() const { comparisons = 0; last_right_ = nullptr; name_comparisons = 0; matched_name.clear(); }
    void Trace(cppgc::Visitor *visitor) const override { CacheManagerHost::Trace(visitor); visitor->Trace(delegate_); visitor->Trace(last_right_); }
    mutable int comparisons = 0, name_comparisons = 0;
    mutable std::vector<std::string> matched_name;
private:
    cppgc::Member<const e::CacheManagerHost> delegate_;
    mutable cppgc::Member<const c::LogicalPlan> last_right_;
};
class CallbackWriteTable final : public c::Table, public c::SupportsWrite, public c::SupportsDeleteV2 {
    struct GCArgs {}; friend struct c::NodeFactory<CallbackWriteTable>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    CallbackWriteTable(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : Table(access) {}
    std::string name() const override { return "callback-target"; }
    c::PlanSchema schema() const override { return {{{"key", d::LogicalType::BIGINT, true, {}, {}}}}; }
    std::vector<c::Column::Ptr> columns() const override {
        auto access = e::CurrentAccess::get();
        return {c::Column::create(access, "key", c::AnnotatedType(d::LogicalType::BIGINT), true)};
    }
    std::set<c::TableCapability> capabilities() const override { return {c::TableCapability::BATCH_WRITE}; }
    c::connector::WriteBuilder::Ptr new_write_builder(c::connector::LogicalWriteInfo::Ptr) const override {
        throw std::logic_error("callback fixture must not build a writer");
    }
    void delete_where(const Predicates &) const override { throw std::logic_error("callback fixture must not execute DELETE"); }
    void Trace(cppgc::Visitor *visitor) const override { Table::Trace(visitor); c::SupportsWrite::Trace(visitor); c::SupportsDeleteV2::Trace(visitor); }
};
class CallbackTableCatalog final : public c::CatalogPlugin, public c::TableCatalog {
    struct GCArgs {}; friend struct c::NodeFactory<CallbackTableCatalog>;
    static GCArgs prepare(e::PlanningOwnerAccess &) { return {}; }
public:
    CallbackTableCatalog(e::PlanningOwnerAccess &access, GCArgs &&) noexcept : CatalogPlugin(access) {}
    void initialize(std::string, c::CaseInsensitiveStringMap) const override { throw std::logic_error("unused catalog initialization"); }
    std::string name() const override { return "callback_catalog"; }
    std::vector<std::shared_ptr<const c::Identifier>> list_tables(const std::vector<std::string> &) const override { throw std::logic_error("unused table listing"); }
    TablePtr load_table(const c::Identifier &) const override { throw std::logic_error("unused table loading"); }
    TablePtr alter_table(const c::Identifier &, const std::vector<c::TableChange::Ptr> &) const override { throw std::logic_error("unused table alteration"); }
    bool drop_table(const c::Identifier &) const override { throw std::logic_error("unused table drop"); }
    void rename_table(const c::Identifier &, const c::Identifier &) const override { throw std::logic_error("unused table rename"); }
    void Trace(cppgc::Visitor *visitor) const override { CatalogPlugin::Trace(visitor); c::TableCatalog::Trace(visitor); }
};
void registered_cache_and_write_callback(const Directory &directory) {
    Owner owner(directory.path/"registered-cache");
    // Select the supported already-disabled path; the host must not fabricate a Session clone.
    owner.conf->set_conf_string("spark.sql.sources.bucketing.autoBucketedScan.enabled", "false");
    owner.conf->set_conf_string("spark.sql.adaptive.applyFinalStageShuffleOptimizations", "false");
    auto access = e::CurrentAccess::get();
    const auto host = make<CallbackCacheHost>(make_native_read_cache_host(access, owner.hints));
    NativeReadSessionOptions options;
    options.cache_host = host;
    options.cache_runtime = make_native_disk_cache_runtime(access);
    const auto session = NativeReadSession::create(access, owner.connection, owner.manager, owner.hints,
        owner.conf_lease, owner.extensions, owner.backend, owner.diagnostics, NativeReadCachePolicy::SharedRegistry, options);
    const auto active = session->activate_query();
    const auto manager = session->cache_manager();
    check(manager->is_empty(), "registered cache fixture has an isolated empty registry");
    const auto range = make<c::Range>(0, 3, 1, std::optional<int32_t>{1});
    manager->cache_query(session, range, std::optional<std::string>{"range-cache"}, storage::StorageLevel::disk_only());
    const auto original = manager->lookup_cached_data(session, range);
    check(original && manager->cached_data().size() == 1, "actual SharedRegistry cache registration publishes an entry");
    manager->recache_by_plan(session, range);
    const auto replacement = manager->lookup_cached_data(session, range);
    check(replacement && replacement != original && replacement->plan()->same_result(*original->plan()),
        "actual CacheManager recache rebuilds representation and preserves normalized key");
    const auto table = make<CallbackWriteTable>();
    const auto target = make<c::DataSourceRelation>(table, c::LogicalPlan::Attributes{
        make<c::AttributeReference>("key", d::LogicalType::BIGINT, true)});
    const auto removal = make<c::DeleteFromTableWithFilters>(target, c::DeleteFromTableWithFilters::Predicates{});
    const auto candidates = make<e::datasources::v2::DataSourceV2Strategy>()->apply(removal);
    check(candidates.size() == 1, "metadata DELETE has one physical candidate");
    const auto physical = access.cast<const e::datasources::v2::DeleteFromTableExec>(candidates[0]);
    check(physical && physical->refresh_cache(), "DELETE strategy supplies the retained refresh callback");
    host->reset();
    physical->refresh_cache()->apply();
    check(host->comparisons == 1 && host->last_right() == target && manager->cached_data().size() == 1 &&
        manager->cached_data()[0] == replacement, "actual callback matches retained target relation and leaves unrelated registered cache intact");
    const auto catalog = make<CallbackTableCatalog>();
    const auto id = c::Identifier::of({"MiXed"}, "old");
    const auto resolved = make<c::ResolvedTable>(catalog, id, table, target->output());
    const auto rename_command = make<c::RenameTable>(resolved, std::vector<std::string>{"MiXed", "new"}, false);
    const auto rename_candidates = make<e::datasources::v2::DataSourceV2Strategy>()->apply(rename_command);
    check(rename_candidates.size() == 1, "rename has one physical candidate");
    const auto rename = access.cast<const e::datasources::v2::RenameTableExec>(rename_candidates[0]);
    check(rename && rename->invalidate_cache(), "rename strategy supplies actual uncache callback");
    host->reset();
    const auto previous_level = rename->invalidate_cache()->apply();
    const auto observed = access.cast<const c::DataSourceRelation>(host->last_right());
    check(!previous_level && host->comparisons == 2 && observed && observed->table() == table &&
        observed->catalog() == catalog && observed->identifier()->equals(*id) && manager->cached_data()[0] == replacement,
        "uncached rename target is rebuilt from original catalog/id and returns absent storage level without disturbing other cache");
    DuckDBExecutor writer((directory.path/"cache-source-writer").string());
    const auto file = directory.path/"cache-source.parquet";
    writer.query("COPY (SELECT i::BIGINT key FROM range(2) t(i)) TO " + sql_string(file.string()) + " (FORMAT PARQUET)");
    const auto fixed = discover_parquet_table({file});
    const auto splits = make<SplitCounter>();
    const auto unqualified = access.cast<const c::DataSourceRelation>(fixed_relation("cache-source", fixed, splits));
    check(bool(unqualified), "actual fixed read fixture produces a native table relation");
    const auto cached_id = c::Identifier::of({"MiXed"}, "cached");
    const auto cached_source = make<c::DataSourceRelation>(unqualified->table(), unqualified->output(), catalog, cached_id);
    const auto cached_target = make<c::ResolvedTable>(catalog, cached_id, cached_source->table(), cached_source->output());
    const auto cached_rename_command = make<c::RenameTable>(cached_target, std::vector<std::string>{"MiXed", "renamed"}, false);
    const auto cached_rename = access.cast<const e::datasources::v2::RenameTableExec>(
        make<e::datasources::v2::DataSourceV2Strategy>()->apply(cached_rename_command).at(0));
    check(bool(cached_rename), "native cached table rename receives the actual private callback");
    const auto level = storage::StorageLevel::disk_only();
    manager->cache_query(session, cached_source, std::optional<std::string>{"source-cache"}, level);
    const auto direct_entry = manager->lookup_cached_data(session, cached_source);
    check(direct_entry && manager->cached_data().size() == 2, "native fixed source is registered beside unrelated Range cache");
    const auto refresh_command = make<c::RefreshTable>(cached_target);
    const auto refresh_candidates = make<e::datasources::v2::DataSourceV2Strategy>()->apply(refresh_command);
    check(refresh_candidates.size() == 1, "refresh table has one physical candidate");
    const auto refresh_table = access.cast<const e::datasources::v2::RefreshTableExec>(refresh_candidates[0]);
    check(refresh_table && refresh_table->refresh_cache(), "refresh table strategy retains actual RecacheResolvedTable callback");
    refresh_table->refresh_cache()->apply();
    const auto refreshed_entry = manager->lookup_cached_data(session, cached_source);
    check(refreshed_entry && refreshed_entry != direct_entry && manager->cached_data().size() == 2 &&
        refreshed_entry->cached_representation()->cache_builder()->storage_level()->equals(*level) &&
        refreshed_entry->cached_representation()->cache_builder()->table_name() == std::optional<std::string>{"source-cache"},
        "actual resolved-table recache replaces target representation and preserves storage level/name");
    check(manager->lookup_cached_data(session, range) == replacement, "resolved-table recache leaves unrelated Range representation unchanged");
    host->reset();
    const auto cached_level = cached_rename->invalidate_cache()->apply();
    check(cached_level && (*cached_level)->equals(*level) && manager->cached_data().size() == 1 &&
        manager->cached_data()[0] == replacement, "rename callback returns actual cached storage level and removes only matched table entry");
    const auto derived = make<c::Project>(c::Project::ProjectList{
        make<c::Alias>(bind_native_binary_arithmetic(*owner.connection.get(), make<c::Add>(
            cached_source->output()[0], make<c::Literal>(d::Value::BIGINT(1)))), "derived_key")}, cached_source);
    manager->cache_query(session, derived, std::optional<std::string>{"derived-cache"}, level);
    check(manager->cached_data().size() == 2 && manager->lookup_cached_data(session, derived),
        "native derived plan is registered independently of its uncached source");
    check(!manager->lookup_cached_data(session, cached_source), "computed derived cache is not a direct source cache entry");
    host->reset();
    const auto derived_level = cached_rename->invalidate_cache()->apply();
    check(!derived_level && manager->cached_data().size() == 1 && manager->cached_data()[0] == replacement,
        "rename cascade removes dependent cached plan without inventing a direct source storage level");
    const auto renamed_id = c::Identifier::of({"MiXed"}, "renamed");
    const auto renamed_relation = c::DataSourceRelation::create(access, cached_source->table(), catalog, renamed_id);
    check(cached_rename->cache_table() && cached_level, "rename retains recache callback and actual previous level");
    cached_rename->cache_table()->apply(session, renamed_relation, std::optional<std::string>{"renamed-cache"}, *cached_level);
    const auto renamed_entry = manager->lookup_cached_data(session, renamed_relation);
    check(renamed_entry && manager->cached_data().size() == 2 &&
        renamed_entry->cached_representation()->cache_builder()->storage_level()->equals(*level) &&
        renamed_entry->cached_representation()->cache_builder()->table_name() == std::optional<std::string>{"renamed-cache"} &&
        manager->lookup_cached_data(session, range) == replacement,
        "actual CacheRenamedTable registers supplied relation, name and level while retaining unrelated cache");
    const auto drop_name = make<c::ResolvedIdentifier>(catalog, renamed_id);
    const auto drop_command = make<c::DropTable>(drop_name, true, false);
    const auto drop_candidates = make<e::datasources::v2::DataSourceV2Strategy>()->apply(drop_command);
    check(drop_candidates.size() == 1, "drop table strategy has one physical candidate");
    const auto drop = access.cast<const e::datasources::v2::DropTableExec>(drop_candidates[0]);
    check(drop && drop->invalidate_cache(), "drop table strategy provides actual captured-name invalidation callback");
    host->reset();
    for (int attempt = 1; attempt <= 2; ++attempt) {
        try { drop->invalidate_cache()->apply(); throw std::runtime_error("expected native table/view matcher refusal"); }
        catch (const e::UnsupportedQueryExecutionPath &error) {
            check(std::string(error.what()).find("CacheManager requires its actual table/view metadata matcher") != std::string::npos,
                "actual native host refuses unavailable name-based table/view matching");
        }
        check(host->name_comparisons == attempt && host->matched_name == std::vector<std::string>{"callback_catalog", "MiXed", "renamed"} &&
            manager->cached_data().size() == 2 && manager->cached_data()[0] == renamed_entry,
            "drop callback forwards captured multipart name and failed matcher leaves cache registry unchanged");
    }
    c::CurrentUserContext::Scope actor(std::string("ut_cache"));
    const auto spec = make<c::TableSpec>(c::TableSpec::Properties{}, std::optional<std::string>{"parquet"},
        c::TableSpec::Properties{}, std::optional<std::string>{}, std::optional<std::string>{}, std::optional<std::string>{},
        c::SerdeInfo::Ptr{}, false);
    const auto replace_command = make<c::ReplaceTable>(drop_name, c::V2CreateTablePlan::Columns{},
        c::V2CreateTablePlan::Transforms{}, c::TableSpecification{spec}, false);
    const auto replace_candidates = make<e::datasources::v2::DataSourceV2Strategy>()->apply(replace_command);
    check(replace_candidates.size() == 1, "replace table strategy has one physical candidate");
    const auto replace = access.cast<const e::datasources::v2::ReplaceTableExec>(replace_candidates[0]);
    check(replace && replace->invalidate_cache(), "replace table strategy provides actual invalidation callback");
    replace->invalidate_cache()->apply(catalog, renamed_relation->table(), renamed_id);
    check(manager->cached_data().size() == 1 && manager->cached_data()[0] == replacement,
        "actual replaced-table callback reconstructs supplied native source key and removes matched registered cache");
    manager->cache_query(session, derived, std::optional<std::string>{"write-dependent"}, level);
    check(manager->cached_data().size() == 2, "dependent native cache exists before table invalidation");
    replace->invalidate_cache()->apply(catalog, cached_source->table(), cached_id);
    check(manager->cached_data().size() == 1 && manager->cached_data()[0] == replacement,
        "actual table invalidation callback cascades through dependent native cache and retains unrelated entry");
    check(splits->value == 0 && owner.trace->compilations == 0,
        "source cache registration, recache and cascade prepare metadata without splitting files or compiling Tasks");
    manager->clear_cache();
    check(manager->is_empty() && owner.trace->compilations == 0, "cache metadata registration/rebuild/callback never compiles a Task or fills cache payloads");
}

void use_strategy_with_actual_manager(const Directory &directory) {
    Owner owner(directory.path/"use-strategy");
    const auto session = owner.session();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto plugin = make<Plugin>();
    const auto unresolved = make<c::UnresolvedNamespace>(std::vector<std::string>{"pending"});
    check(!e::QueryExecutionSession::active_session(), "USE fixture starts without active Session");
    check(strategy->apply(make<c::SetCatalogAndNamespace>(unresolved)).empty(),
        "unresolved USE target declines without requiring a Session");
    {
        const auto active = session->activate_query();
        for (const auto &parts : std::vector<std::vector<std::string>>{{}, {"MiXed", "a.b"}}) {
            const auto target = make<c::ResolvedNamespace>(plugin, parts, c::ResolvedNamespace::Properties{});
            const auto logical = make<c::SetCatalogAndNamespace>(target);
            const auto candidates = strategy->apply(logical);
            check(candidates.size() == 1, "resolved USE target has one physical candidate");
            const auto physical = e::CurrentAccess::get().cast<const e::datasources::v2::SetCatalogAndNamespaceExec>(candidates[0]);
            check(physical && physical->session() == session && physical->catalog_manager() == owner.manager &&
                physical->catalog_manager() == session->analyzer()->catalog_manager() &&
                physical->catalog_name() == std::optional<std::string>{"spark_catalog"},
                "USE dispatch takes CatalogManager from the actual active Session Analyzer");
            check(physical->namespace_parts().has_value() == !parts.empty() &&
                (parts.empty() || *physical->namespace_parts() == parts),
                "empty USE namespace becomes absent optional; nonempty raw multipart name is preserved");
        }
        check(owner.catalog->namespace_calls == 0, "USE planning does not query default database or execute namespace setters");
    }
    check(!e::QueryExecutionSession::active_session(), "USE planning scope restores inactive Session binding");
    const auto resolved = make<c::ResolvedNamespace>(plugin, std::vector<std::string>{}, c::ResolvedNamespace::Properties{});
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::SetCatalogAndNamespace>(resolved)); });
}

void analyze_tables_strategy_with_actual_manager(const Directory &directory) {
    Owner owner(directory.path/"analyze-tables-strategy");
    const auto session = owner.session();
    const auto strategy = make<e::datasources::v2::DataSourceV2Strategy>();
    const auto unresolved = make<c::UnresolvedNamespace>(std::vector<std::string>{"pending"});
    check(strategy->apply(make<c::AnalyzeTables>(unresolved, false)).empty(),
        "unresolved ANALYZE TABLES declines before requiring an active Session");
    const auto active = session->activate_query();
    const auto plugin = make<Plugin>();
    const auto target = make<c::ResolvedNamespace>(plugin, std::vector<std::string>{"MiXed"},
        c::ResolvedNamespace::Properties{});
    for (const bool no_scan : {false, true}) {
        const auto candidates = strategy->apply(make<c::AnalyzeTables>(target, no_scan));
        check(candidates.size() == 1, "built-in session catalog yields one ANALYZE TABLES candidate");
        const auto physical = e::CurrentAccess::get().cast<const e::command::ExecutedCommandExec>(candidates[0]);
        check(physical && physical->session() == session, "ANALYZE TABLES preserves active Session");
        const auto command = e::CurrentAccess::get().cast<const e::command::AnalyzeTablesCommand>(physical->cmd());
        check(command && command->database_name() == std::optional<std::string>{"MiXed"} &&
            command->no_scan() == no_scan, "ANALYZE TABLES preserves database spelling and NOSCAN flag");
    }
    for (const auto &parts : std::vector<std::vector<std::string>>{{}, {"a", "b"}}) {
        const auto invalid = make<c::ResolvedNamespace>(plugin, parts, c::ResolvedNamespace::Properties{});
        rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::AnalyzeTables>(invalid, false)); });
    }
    check(session->analyzer()->catalog_manager() == owner.manager,
        "ANALYZE TABLES gate reads the actual Session Analyzer manager");
    owner.manager->settings()->set_v2_session_catalog_implementation("custom");
    rejects<e::UnsupportedQueryExecutionPath>([&] { strategy->apply(make<c::AnalyzeTables>(target, true)); });
    owner.manager->settings()->set_v2_session_catalog_implementation("builtin");
    check(owner.catalog->namespace_calls == 0,
        "ANALYZE TABLES dispatch does not read default database or execute the legacy command");
}

void adaptive_session_dependencies(const Directory &directory) {
    Owner owner(directory.path/"adaptive-session");
    auto session = owner.session();
    check(session->scalar_subquery_runtime() && session->in_subquery_runtime() &&
        session->scalar_subquery_runtime() == session->scalar_subquery_runtime() &&
        session->in_subquery_runtime() == session->in_subquery_runtime(),
        "native Session retains its actual scalar and IN runtime collaborators");
    auto empty = session->adaptive_rules_holder();
    check(empty == session->adaptive_rules_holder() && empty->runtime_optimizer_rules().empty(),
        "native Session retains an actual empty extension holder");
    auto rule = make<AdaptiveRuntimeRule>();
    auto holder = make<e::adaptive::AdaptiveRulesHolder>(e::adaptive::AdaptiveRulesHolder::PhysicalRules{},
        e::adaptive::AdaptiveRulesHolder::LogicalRules{rule});
    auto extended = owner.session(NativeReadCachePolicy::DisabledRegistration, holder);
    check(extended->scalar_subquery_runtime() != session->scalar_subquery_runtime() &&
        extended->in_subquery_runtime() != session->in_subquery_runtime(),
        "independent Sessions must not share mutable subquery runtime attachments");
    check(extended->adaptive_rules_holder() == holder && session->adaptive_rules_holder() == empty,
        "native Session options preserve the supplied extension holder and isolate independent Sessions");
    auto inputs = extended->adaptive_optimizer_inputs();
    check(inputs.local_relations && inputs.cast && inputs.limits.evaluate && inputs.limits.bind_least &&
        inputs.grouping_type_check && inputs.default_literals,
        "native AQE collaborators use the existing controlled DuckDB planning services");
    check(inputs.alias_projection.candidate_limit==100 &&
        !inputs.alias_projection.empty_to_null_ordering_compatible && !inputs.log_sink,
        "narrow AQE inputs preserve the existing projection and logging defaults");
    auto seven=make<c::Literal>(d::Value::INTEGER(7));
    auto evaluation=inputs.limits.evaluate(seven);
    check(evaluation.value() && *evaluation.value()==d::Value::INTEGER(7),
        "AQE constant evaluation uses the fixed native value");
    auto least=inputs.limits.bind_least(make<c::Least>(c::Expression::Children{
        seven,make<c::Literal>(d::Value::INTEGER(2))}));
    auto minimum=inputs.limits.evaluate(least);
    check(minimum.value() && *minimum.value()==d::Value::INTEGER(2),
        "AQE Least binder and evaluator agree with the independently specified minimum");
    auto typed_null=inputs.cast(make<c::Literal>(d::Value(d::LogicalType::SQLNULL)),d::LogicalType::INTEGER);
    auto null_result=inputs.limits.evaluate(typed_null);
    check(typed_null->mode()==c::CastMode::Native && typed_null->binding_matches_input() &&
        null_result.value() && null_result.value()->IsNull() && null_result.value()->type()==d::LogicalType::INTEGER,
        "AQE Cast callback produces an actually evaluable typed native NULL");
    check(inputs.grouping_type_check(d::LogicalType::INTEGER).is_success(),"AQE grouping qualification accepts native INTEGER");
    auto optimizer = make<e::adaptive::AQEOptimizer>(owner.conf_lease, inputs,
        extended->adaptive_rules_holder()->runtime_optimizer_rules());
    auto row = make<c::OneRowRelation>();
    check(optimizer->execute(row)->fast_equals(*row) && rule->calls > 0,
        "native Session runtime extension runs through the actual default AQEOptimizer");
    const auto sentinel = inputs.default_literals(make<c::Literal>(d::Value::INTEGER(1)));
    check(sentinel && sentinel->value() == d::Value::INTEGER(0),
        "AQE uses the Planner's typed zero sentinel for a native INTEGER key");
    rejects<std::invalid_argument>([&] {
        (void)inputs.default_literals(make<c::Literal>(d::Value::LIST(
            d::LogicalType::INTEGER, {d::Value::INTEGER(1)})));
    });
    check(owner.trace->compilations == 0, "constructing AQE dependencies does not compile or execute a Task");
}
void actual_query_execution(const Directory &directory) {
    DuckDBExecutor writer((directory.path/"writer").string());
    const auto a = directory.path/"a.parquet", b = directory.path/"b.parquet";
    for (unsigned file = 0; file < 2; ++file)
        writer.query("COPY (SELECT CASE WHEN i%17=0 THEN NULL ELSE i+" + std::to_string(file*50) +
            " END::BIGINT key,CASE WHEN i%3=0 THEN NULL ELSE i*10 END::BIGINT value FROM range(50)t(i)) TO " +
            sql_string((file?b:a).string()) + " (FORMAT PARQUET)");
    auto fixed = discover_parquet_table({a,b,a});
    fixed.snapshot = SourceSnapshot{"session-fixture",11,"hdfs://metadata-11.json",42};
    auto splits = make<SplitCounter>();
    Owner owner(directory.path/"tasks");
    auto session = owner.session();
    auto logical = input(fixed, splits);
    check(!logical->analyzed(), "Session does not pre-mark the input analyzed");
    auto query = session->execute_plan(logical);
    check(query->analyzed()->analyzed() && query->with_cached_data() == query->with_cached_data(),
        "original Analyzer and QueryExecution own analysis and cached lazy phase");
    auto normalized = query->normalized();
    check(session->use_cached_data(normalized) == normalized, "explicit no-registration policy preserves real cache-miss identity");
    auto prepared = query->executed_plan();
    check(splits->value == 0 && prepared->output().size() == 3, "original preparation does not split/read source");
    auto planning_rdd = query->to_rdd();
    check(owner.trace->compilations == 0, "planning view construction does not compile a Task program");
    auto rdd = e::export_execution_rdd(planning_rdd);
    check(planning_rdd == query->to_rdd() && rdd->get_num_partitions() == 3 && splits->value == 1,
        "original QueryExecution and SQLExecutionRDD publish one actual three-part lineage");
    check(owner.trace->compilations == 1 && owner.trace->compilation_thread == std::this_thread::get_id(),
        "execution export seals exactly once on the planning owner before Tasks execute");
    Rows rows;
    const auto parts = rdd->partitions();
    for (int32_t i = 0; i < 3; ++i) {
        auto context = std::make_shared<Context>(i,3);
        auto iterator = rdd->iterator(*parts->at(i), *context);
        auto values = drain(iterator); rows.insert(rows.end(), values.begin(), values.end());
        context->mark_task_completed(); iterator.reset();
    }
    Rows expected;
    for (unsigned file : {0U,1U,0U}) for (unsigned i=0; i<50; ++i) if (i%17) {
        const auto key = std::to_string(i+file*50);
        expected.push_back((i%3?std::to_string(i*10):"NULL") + "|" + key + "|" + key);
    }
    std::sort(rows.begin(),rows.end()); std::sort(expected.begin(),expected.end());
    check(rows == expected && owner.trace->compilations == 1 && owner.trace->executors == 3 &&
        owner.trace->live_leases == 0 && !owner.trace->lease_closed_while_active,
        "Session composition changed native values, duplicates, NULLs, tasks or input lifetime");
    check(owner.catalog->namespace_calls == 0, "fully bound read never fabricates or requests namespace metadata");
    check(!NativeReadSession::active_session(), "all QueryExecution activation scopes restored no active Session");
}
// Fixed Spark QueryExecution stage clones and TreeNodeSuite clone/tag cases:
// relational nodes isolate phase-local state; non-child expressions stay shared.
void project_filter_stage_contract(const Directory &directory) {
    Owner owner(directory.path / "stage-contract");
    auto session = owner.session();
    auto access = e::CurrentAccess::get();
    const auto active = session->activate_query();
    auto range = make<c::Range>(0, 3, 1, std::optional<int32_t>{1});
    auto key = range->output().at(0);
    CatalystExpressionCompiler compiler(*owner.connection.get(), c::AttributeSeq({key}));
    auto condition = compiler.bind_comparison(make<c::GreaterThan>(key, make<c::Literal>(d::Value::BIGINT(0))));
    auto logical = make<c::Project>(c::Project::ProjectList{
        make<c::Alias>(key, "first"), make<c::Alias>(key, "second")}, make<c::Filter>(condition, range));
    auto query = session->execute_plan(logical);
    auto optimized = access.cast<const c::Project>(query->optimized_plan());
    auto logical_filter = optimized ? access.cast<const c::Filter>(optimized->child()) : Borrow<c::Filter>{};
    check(optimized && logical_filter, "ordinary optimization retains the selected Project/Filter shape");
    const c::TreeNodeTag<std::string> node_tag{"stage-contract-node"};
    const c::TreeNodeTag<std::string> expression_tag{"stage-contract-expression"};
    optimized->set_tag_value(node_tag, std::string("logical"));
    logical_filter->set_tag_value(node_tag, std::string("logical-filter"));
    optimized->project_list()[0]->set_tag_value(expression_tag, std::string("shared-description"));
    // clone rebuilds relation children and their lazy slots, not every reachable object.
    auto logical_copy = access.cast<const c::Project>(optimized->clone());
    auto copied_filter = access.cast<const c::Filter>(logical_copy->child());
    check(logical_copy != optimized && copied_filter != logical_filter && logical_copy->analyzed() &&
        logical_copy->project_list()[0] == optimized->project_list()[0] && copied_filter->condition() == logical_filter->condition(),
        "logical clone isolates relation identities and preserves analyzed state and expression identities");
    logical_copy->set_tag_value(node_tag, std::string("copy"));
    check(optimized->get_tag_value(node_tag) == std::optional<std::string>("logical"), "logical clone tag writes do not modify source node");
    auto candidate = access.cast<const e::ProjectExec>(query->spark_plan());
    auto candidate_filter = candidate ? access.cast<const e::FilterExec>(candidate->child()) : Borrow<e::FilterExec>{};
    check(candidate && candidate_filter && candidate->project_list()[0] == optimized->project_list()[0] &&
        candidate_filter->condition() == logical_filter->condition(), "real planner retains the stable expression descriptions");
    candidate->set_tag_value(node_tag, std::string("candidate"));
    candidate_filter->set_tag_value(node_tag, std::string("candidate-filter"));
    auto prepared = access.cast<const e::ProjectExec>(query->executed_plan());
    auto prepared_filter = prepared ? access.cast<const e::FilterExec>(prepared->child()) : Borrow<e::FilterExec>{};
    check(prepared && prepared_filter && prepared != candidate && prepared_filter != candidate_filter &&
        prepared->id() != candidate->id() && prepared_filter->id() != candidate_filter->id(), "physical preparation owns fresh Project/Filter nodes and plan ids");
    check(prepared->get_tag_value(node_tag) == std::optional<std::string>("candidate") &&
        prepared_filter->get_tag_value(node_tag) == std::optional<std::string>("candidate-filter"), "physical clone carries existing node tags");
    prepared->set_tag_value(node_tag, std::string("prepared"));
    prepared_filter->unset_tag_value(node_tag);
    check(candidate->get_tag_value(node_tag) == std::optional<std::string>("candidate") &&
        candidate_filter->get_tag_value(node_tag) == std::optional<std::string>("candidate-filter") &&
        optimized->get_tag_value(node_tag) == std::optional<std::string>("logical"), "physical tag update/removal stays within its owning node");
    check(prepared->project_list()[0] == candidate->project_list()[0] && prepared_filter->condition() == candidate_filter->condition() &&
        prepared->project_list()[0]->get_tag_value(expression_tag) == std::optional<std::string>("shared-description"), "shared expression tags are not a separate per-stage namespace");
    auto canonical = prepared->canonicalized();
    auto original_rdd = query->to_rdd();
    auto original_core = prepared->execute();
    check(query->to_rdd() == original_rdd && prepared->execute() == original_core, "each original stage reuses its own completed result");
    auto physical_copy = access.cast<const e::ProjectExec>(prepared->clone());
    auto physical_filter_copy = access.cast<const e::FilterExec>(physical_copy->child());
    check(physical_copy->id() != prepared->id() && physical_filter_copy->id() != prepared_filter->id() &&
        !physical_copy->is_canonicalized_plan() && physical_copy->canonicalized() != canonical,
        "physical clone recomputes canonical state and has independent node ids");
    physical_copy->bind_rdd_backend(owner.backend);
    auto copied_rdd = physical_copy->execute();
    check(copied_rdd != original_core && copied_rdd == physical_copy->execute(), "physical copy initializes its own execution result rather than inheriting the original cache");
    auto filter_metric = prepared_filter->metrics().at("numOutputRows");
    auto copied_metric = physical_filter_copy->metrics().at("numOutputRows");
    check(filter_metric != copied_metric, "actual FilterExec metrics are initialized independently on the clone");
    check(owner.trace->compilations == 0, "stage isolation inspection does not seal a Task program");
}
void cbo_physical_preparation(const Directory &directory) {
    for (const auto &[rows_known, reorder] : {std::pair{true, true}, std::pair{false, true}, std::pair{true, false}}) {
        Owner owner(directory.path / "cbo-tasks");
        owner.conf->set_conf_string("spark.sql.cbo.enabled", "true");
        owner.conf->set_conf_string("spark.sql.cbo.joinReorder.enabled", reorder ? "true" : "false");
        owner.conf->set_conf_string("spark.sql.autoBroadcastJoinThreshold", "-1");
        owner.conf->set_conf_string("spark.sql.adaptive.enabled", "false");
        auto session = owner.session();
        auto splits = make<SplitCounter>();
        const auto relation = [&](const std::string &name, uint64_t rows, bool known) {
            TableDefinition fixed({directory.path / (name + ".parquet")}, {{7, "key", {LogicalTypeId::BigInt}, false}});
            TableStatistics statistics;
            statistics.rows = rows;
            statistics.rows_known = known;
            fixed.statistics = statistics;
            return fixed_relation(name, fixed, splits);
        };
        const auto large = relation("cbo_large", 10000, true);
        const auto medium = relation("cbo_medium", 100, true);
        const auto small = relation("cbo_small", 1, rows_known);
        const c::LogicalPlan::Attributes keys{large->output()[0], medium->output()[0], small->output()[0]};
        CatalystExpressionCompiler compiler(*owner.connection.get(), c::AttributeSeq(keys));
        const auto first = compiler.bind_equality(make<c::EqualTo>(keys[0], keys[1]));
        const auto second = compiler.bind_equality(make<c::EqualTo>(keys[1], keys[2]));
        const auto inner = make<c::Join>(large, medium, make<c::Inner>(), first);
        const auto query = session->execute_plan(make<c::Join>(inner, small, make<c::Inner>(), second));

        const auto optimized = query->optimized_plan();
        const auto join_output = [](const auto &node, const auto &left, const auto &right) {
            return node->output().size() == 2 && node->output_set().contains(*left) &&
                node->output_set().contains(*right);
        };
        auto access = e::CurrentAccess::get();
        c::LogicalPlan::Attributes intermediate;
        const bool has_intermediate = optimized->exists([&](const LP &node) {
            if (!access.cast<const c::Join>(node) || node->output().size() != 2) return false;
            intermediate = node->output();
            return true;
        });
        check(has_intermediate, "optimized plan must contain an intermediate Join");
        if (rows_known && reorder)
            check((intermediate[0]->expr_id() == keys[1]->expr_id() && intermediate[1]->expr_id() == keys[2]->expr_id()) ||
                (intermediate[0]->expr_id() == keys[2]->expr_id() && intermediate[1]->expr_id() == keys[1]->expr_id()),
                "CBO must select the smaller intermediate Join");
        const auto prepared = query->executed_plan();
        check(prepared->exists([&](const e::SparkPlan::Ptr &node) {
            return access.cast<const e::joins::ShuffledJoin>(node) && join_output(node, intermediate[0], intermediate[1]);
        }), "physical preparation must honor the optimized intermediate Join");
        check(prepared->exists([&](const e::SparkPlan::Ptr &node) {
            return bool(access.cast<const e::exchange::ShuffleExchangeExec>(node));
        }) && e::exchange::ValidateRequirements::validate(*prepared),
            "every CBO mode must supply the required Shuffle, distribution and ordering");
        const auto output = prepared->output();
        check(output.size() == keys.size(), "physical preparation must preserve the public output width");
        for (size_t index = 0; index < keys.size(); ++index)
            check(output[index]->expr_id() == keys[index]->expr_id(),
                "physical preparation must preserve the order and identity of public fields");
        check(splits->value == 0, "physical preparation must not enumerate fixed source splits");
    }
}

void scopes_and_owners(const Directory &directory) {
    Owner owner(directory.path/"scope-tasks");
    auto session = owner.session();
    auto access = e::CurrentAccess::get();
    auto nested_lease = c::NativeSQLConfLease::create(); auto nested_conf = nested_lease.get(); configure(nested_conf);
    NativeReadSessionOptions options;
    auto nested = NativeReadSession::create(access, owner.connection, owner.manager, owner.hints, nested_lease, owner.extensions,
        owner.backend, owner.diagnostics, NativeReadCachePolicy::DisabledRegistration, options);
    const auto previous_conf = sql::internal::SQLConf::get();
    check(!NativeReadSession::active_session(), "root starts without an invented default Session");
    {
        auto active = session->activate();
        check(NativeReadSession::active_session() == session && sql::internal::SQLConf::get() == owner.conf,
            "activation uses actual Session and ExistingScope SQLConf");
        struct ScopeProbe {};
        try {
            auto inside = nested->activate();
            check(NativeReadSession::active_session() == nested && sql::internal::SQLConf::get() == nested_conf,
                "nested Session activates its actual configuration");
            throw ScopeProbe{};
        } catch (const ScopeProbe &) {}
        check(NativeReadSession::active_session() == session && sql::internal::SQLConf::get() == owner.conf,
            "exceptional nested exit restores exact prior Session and SQLConf");
    }
    check(!NativeReadSession::active_session() && sql::internal::SQLConf::get() == previous_conf,
        "outer exit restores original source configuration scope");
    std::exception_ptr missing_bootstrap;
    std::thread foreign([&] { try { session->activate(); } catch (...) { missing_bootstrap = std::current_exception(); } });
    foreign.join(); check(bool(missing_bootstrap), "foreign thread cannot silently bootstrap a Session Context");
    auto retained_scope = nested->activate(); nested = {};
    check(NativeReadSession::active_session()->sql_conf() == nested_conf, "active scope keeps its actual Session pinned after caller releases its Borrow");
    retained_scope.reset(); check(!NativeReadSession::active_session(), "inactive scope restores its predecessor without a Session activation cycle");
    auto query = session->execute_plan(make<c::OneRowRelation>());
    auto error = c::PlanningFailure::capture(access, std::make_exception_ptr(c::AnalysisException("SESSION_TEST", "42000", {}, {}, "diagnostic probe")));
    session->analysis_error(query, error);
    check(owner.diagnostics->calls == 1 && owner.diagnostics->query_id == query->id() && owner.diagnostics->error() == error &&
        owner.diagnostics->observed_session() == session && owner.diagnostics->observed_conf() == owner.conf,
        "diagnostic owner receives actual query identity and exception inside that query Session and SQLConf");
    check(!NativeReadSession::active_session() && sql::internal::SQLConf::get() == previous_conf,
        "successful diagnostics restores the caller with no active Session");
    {
        auto outer_session = NativeReadSession::create(access, owner.connection, owner.manager, owner.hints, nested_lease,
            owner.extensions, owner.backend, owner.diagnostics, NativeReadCachePolicy::DisabledRegistration, options);
        auto outer = outer_session->activate();
        session->analysis_error(query, error);
        check(owner.diagnostics->observed_session() == session && owner.diagnostics->observed_conf() == owner.conf &&
            NativeReadSession::active_session() == outer_session && sql::internal::SQLConf::get() == nested_conf,
            "diagnostic activation restores a different outer Session and SQLConf after success");
        owner.diagnostics->fail = true;
        bool callback_failed = false;
        try { session->analysis_error(query, error); }
        catch (const std::runtime_error &failure) {
            check(std::string(failure.what()) == "actual diagnostic owner failure", "diagnostic failure identity is preserved");
            callback_failed = true;
        }
        owner.diagnostics->fail = false;
        check(callback_failed && owner.diagnostics->observed_session() == session &&
            owner.diagnostics->observed_conf() == owner.conf && NativeReadSession::active_session() == outer_session &&
            sql::internal::SQLConf::get() == nested_conf,
            "throwing diagnostic owner restores exact outer Session and configuration without swallowing its error");
        auto invalid_query = session->execute_plan(make<c::Filter>(
            make<c::Literal>(d::Value::INTEGER(1)), make<c::OneRowRelation>()));
        const auto before = owner.diagnostics->calls;
        for (int attempt = 0; attempt < 2; ++attempt) {
            bool analysis_failed = false;
            try { invalid_query->assert_analyzed(); }
            catch (const c::AnalysisException &failure) {
                check(failure.condition == "DATATYPE_MISMATCH.FILTER_NOT_BOOLEAN" && failure.sql_state == "42K09",
                    "real Analyzer retains the original non-Boolean Filter analysis error");
                analysis_failed = true;
            }
            check(analysis_failed && owner.diagnostics->calls == before + attempt + 1 &&
                owner.diagnostics->query_id == invalid_query->id() && owner.diagnostics->observed_session() == session &&
                owner.diagnostics->observed_conf() == owner.conf && NativeReadSession::active_session() == outer_session &&
                sql::internal::SQLConf::get() == nested_conf,
                "real QueryExecution analysis failure reports per assert with query scope and restores caller");
        }
    }
    check(!NativeReadSession::active_session() && sql::internal::SQLConf::get() == previous_conf,
        "analysis error reporting leaves no Session or configuration scope behind");
    const auto calls_before_null = owner.diagnostics->calls;
    rejects<std::invalid_argument>([&] { session->analysis_error(query, {}); });
    check(owner.diagnostics->calls == calls_before_null && !NativeReadSession::active_session() &&
        sql::internal::SQLConf::get() == previous_conf, "null diagnostic failure is rejected before activation or callback");
    rejects<e::UnsupportedQueryExecutionPath>([&] { owner.session(static_cast<NativeReadCachePolicy>(99)); });
    rejects<std::invalid_argument>([&] { NativeReadSession::create(access, owner.connection, owner.manager, owner.hints, owner.conf_lease,
        owner.extensions, owner.backend, {}, NativeReadCachePolicy::DisabledRegistration, options); });
    rejects<c::UnsupportedOptimizerPath>([&] { session->use_cached_data(make<c::Distinct>(make<c::OneRowRelation>())); });
    auto streaming = make<c::LocalRelation>(c::LogicalPlan::Attributes{}, e::PlanningBorrow<const c::LocalRelationData>{}, true);
    rejects<e::UnsupportedQueryExecutionPath>([&] { session->check_for_batch(streaming); });

}
void session_and_connection_lifetime(const Directory &directory) {
    e::PlanningHeapHost host;
    std::weak_ptr<d::Connection> connection;
    auto query = host.export_root([&](e::PlanningOwnerAccess &access) {
        auto root = util::ThreadContext::bind_root(); test::initialize_planner_conf();
        Owner owner(directory.path/"retained-session");
        connection = owner.connection.get();
        auto session = owner.session();
        auto result = session->execute_plan(make<c::OneRowRelation>());
        auto error = c::PlanningFailure::capture(access, std::make_exception_ptr(
            c::AnalysisException("SESSION_TEST", "42000", {}, {}, "retained diagnostic cycle")));
        session->analysis_error(result, error);
        // Diagnostics now has real Members back to this Session and failure.
        return result;
    });
    host.collect();
    check(!connection.expired(), "external QueryExecution root retains its actual Session and compilation Connection across collection");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto root = util::ThreadContext::bind_root(); test::initialize_planner_conf();
        check(access.borrow(query)->logical()->node_name() == "OneRowRelation", "retained QueryExecution remains usable in a new owner frame");
    });
    query.reset(); host.collect();
    check(connection.expired(), "dropping the query root collects the actual Session/Diagnostics cycle and releases its native Connection");
    host.close();
}

void adaptive_inputs_lifetime(const Directory &directory) {
    e::PlanningHeapHost host;
    std::weak_ptr<d::Connection> connection;
    auto optimizer=host.export_root([&](e::PlanningOwnerAccess &) {
        auto root=util::ThreadContext::bind_root(); test::initialize_planner_conf();
        Owner owner(directory.path/"adaptive-input-lifetime");
        connection=owner.connection.get();
        auto session=owner.session();
        return make<e::adaptive::AQEOptimizer>(owner.conf_lease,session->adaptive_optimizer_inputs());
    });
    host.collect();
    check(!connection.expired(),"AQE optimizer alone retains narrow native service captures after Session collection");
    host.invoke([&](e::PlanningOwnerAccess &access) {
        auto root=util::ThreadContext::bind_root(); test::initialize_planner_conf();
        auto a=make<c::AttributeReference>("a",d::LogicalType::INTEGER,false);
        auto empty=make<c::LocalRelation>(c::LogicalPlan::Attributes{a});
        d::DuckDB database(nullptr);
        auto input_connection=NativePlanningConnection::create(std::make_unique<d::Connection>(database));
        auto rows=input_connection.get()->Query("VALUES (7::INTEGER),(11::INTEGER)");
        check(!rows->HasError(),"fixed AQE local input succeeds");
        auto chunk=rows->Fetch();
        auto data=catalyst_local_relation_data(std::make_shared<NativeLocalRelationData>(input_connection,
            rows->GetTypes(),std::vector<std::reference_wrapper<d::DataChunk>>{*chunk}));
        auto nonempty=make<c::LocalRelation>(c::LogicalPlan::Attributes{a},data);
        auto projected=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(make<c::Literal>(d::Value::INTEGER(42)),"value")},nonempty);
        auto result=access.cast<const c::LocalRelation>(access.borrow(optimizer)->execute(projected));
        check(result && result->data() && result->output().size()==1 &&
            result->output()[0]->data_type()==d::LogicalType::INTEGER,
            "retained actual AQE optimizer uses the native local evaluator across frames");
        std::vector<int32_t> values;
        native_local_relation_data(*result->data())->for_each_chunk([&](const d::DataChunk &batch) {
            for(d::idx_t row=0;row<batch.size();++row) values.push_back(batch.GetValue(0,row).GetValue<int32_t>());
        });
        check(values==std::vector<int32_t>({42,42}),"retained AQE evaluator produces both independently expected projection values");
        auto left=make<c::Project>(c::Project::ProjectList{
            make<c::Alias>(make<c::Literal>(d::Value::INTEGER(7)),"left")},make<c::OneRowRelation>());
        auto joined=make<c::Join>(left,empty,make<c::LeftOuter>());
        auto outer=access.cast<const c::Project>(access.borrow(optimizer)->execute(joined));
        check(outer && outer->output().size()==2 && outer->output()[1]->expr_id()==a->expr_id(),
            "retained actual AQE empty propagation preserves the NULL-side output identity");
        auto alias=outer ? access.cast<const c::Alias>(outer->project_list()[1]) : Borrow<c::Alias>{};
        auto cast=alias ? access.cast<const c::Cast>(alias->child()) : Borrow<c::Cast>{};
        check(cast && cast->mode()==c::CastMode::Native && cast->resolved() && cast->binding_matches_input(),
            "retained actual AQE optimizer invokes the narrow native Cast callback");
    });
    optimizer.reset(); host.collect();
    check(connection.expired(),"releasing the final AQE optimizer root releases its native connection");
    host.close();
}

void cache_statistics_boundaries(const Directory &directory) {
    auto access=e::CurrentAccess::get();
    Owner owner(directory.path/"statistics-boundaries");
    auto session=owner.session();
    owner.conf->set_conf_string("spark.sql.cbo.enabled","false");
    auto before=session->cache_statistics_options();
    owner.conf->set_conf_string("spark.sql.cbo.enabled","true");
    auto after=session->cache_statistics_options();
    check(!before.cbo_enabled && after.cbo_enabled && !before.cbo_enabled,
        "estimation inputs freeze CBO at each call rather than reuse a Session snapshot");
    check(!after.testing && !after.local_relation_row_count_in_tests && !after.histogram_enabled &&
        after.histogram_num_bins==254 && after.default_size_in_bytes==std::numeric_limits<int64_t>::max() &&
        after.distinct_keys.propagate_distinct_keys_enabled,"narrow estimation keeps the existing option defaults");
    auto seven=make<c::Literal>(d::Value::INTEGER(7));
    auto evaluated=after.constant_evaluator(seven);
    check(evaluated.value() && *evaluated.value()==d::Value::INTEGER(7),"narrow estimation retains native constant evaluation");
    const auto preparation = session->native_batch_preparation_options();
    check(preparation && preparation->requirements.statistics.constant_evaluator &&
        preparation->requirements.statistics.distinct_keys.default_literal,
        "physical preparation receives the native statistics collaborators");
    const auto &physical_statistics = preparation->requirements.statistics;
    auto physical_value = physical_statistics.constant_evaluator(seven);
    check(physical_value.value() && *physical_value.value() == d::Value::INTEGER(7),
        "physical statistics retain native constant evaluation");
    auto physical_default = physical_statistics.distinct_keys.default_literal(seven);
    check(physical_default && physical_default->value() == d::Value::INTEGER(0),
        "physical statistics retain typed NULL-safe join-key defaults");
    auto sentinel=after.distinct_keys.default_literal(seven);
    check(sentinel && sentinel->value()==d::Value::INTEGER(0),"narrow distinct-key input retains the typed default literal");
    const auto attr=make<c::AttributeReference>("cached",d::LogicalType::INTEGER);
    const auto empty=test::cache_description::make_relation(access,c::LogicalPlan::Attributes{attr});
    using Relation=e::columnar::InMemoryRelation;
    const c::Statistics initial(100,c::BigInt(3));
    auto relation=make<Relation>(empty->output(),empty->cache_builder(),c::SortOrder::Ordering{},initial);
    // The description Session has no estimation service and all computation
    // methods reject. Both the real relation and scan must only read metadata.
    auto scan=make<e::columnar::InMemoryTableScanExec>(relation->output(),c::LogicalPlan::Expressions{},relation);
    check(scan->runtime_statistics()==initial && relation->compute_stats()==relation->compute_stats(after),
        "cold cache reads saved statistics without requesting estimation services");
    relation->update_stats(9,{});
    auto updated=scan->runtime_statistics();
    check(updated.size_in_bytes==100 && updated.row_count==c::BigInt(9),"cache statistic reads see the owner's update without re-estimation");
    bool uninitialized=false;
    try {empty->compute_stats();} catch(const std::logic_error &error) {
        uninitialized=std::string(error.what())=="cache relation has no source plan statistics";
    }
    check(uninitialized,"uninitialized cache statistics still reject instead of inventing zeros");
    auto native_scan=make<e::columnar::InMemoryTableScanExec>(relation->output(),c::LogicalPlan::Expressions{},relation,session);
    auto raw=owner.connection.get();
    auto mutation=raw->Query("SET SESSION integer_division=true");
    check(!mutation->HasError(),"native environment mutation fixture succeeds");
    bool invalid_environment=false;
    try {session->cache_statistics_options();} catch(const std::invalid_argument &) {invalid_environment=true;}
    check(invalid_environment,"new estimation inputs retain native environment admission");
    check(native_scan->runtime_statistics()==updated,"saved statistic reads do not depend on a usable native computation connection");
    auto restored=raw->Query("SET SESSION integer_division=false");
    check(!restored->HasError(),"native environment mutation is restored");
    CancellationSource cancellation;
    NativePlanningCancellationScope scope(CancellationContext{}.with(cancellation.token()));
    auto cancelled_connection=scope.create_connection(std::make_unique<d::Connection>(owner.database));
    cancellation.cancel();
    bool cancelled=false;
    try {make_native_read_statistics_options(access,cancelled_connection,owner.conf_lease);}
    catch(const Cancelled &) {cancelled=true;}
    check(cancelled,"estimation input creation still rejects cancellation before native work");
}

} // namespace

static int run_contract() {
    try {
        Directory directory; test::native_query::check_services_backing(directory.path/"provider-backing");
        e::PlanningHeapHost host;
        host.invoke([&](e::PlanningOwnerAccess &) {
            auto root = util::ThreadContext::bind_root(); test::initialize_planner_conf();
            analyzer_session_extensions(directory); registered_cache_and_write_callback(directory); use_strategy_with_actual_manager(directory); analyze_tables_strategy_with_actual_manager(directory); adaptive_session_dependencies(directory); actual_query_execution(directory); cbo_physical_preparation(directory); scopes_and_owners(directory);
        });
        analyzer_extensions_lifetime(directory); session_and_connection_lifetime(directory);
        directory.success = true;
        std::cout << "Native read Session original QueryExecution composition contracts passed\n";
    } catch (const std::exception &error) { ADD_FAILURE() << error.what() << '\n'; return 1; }
    return 0;
}

TEST(NativeReadSession, NativeReadSessionDependenciesAndExecution) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

TEST(NativeReadSession, ShowFunctionsScopesAndCatalogResults) {
    Directory directory;
    e::PlanningHeapHost heap;
    heap.invoke([&](e::PlanningOwnerAccess &) {
        auto root = util::ThreadContext::bind_root();
        test::initialize_planner_conf();
        show_functions_contract(directory);
    });
    heap.close();
    directory.success = true;
}

TEST(NativeReadSession, ProjectFilterStageIsolationAndSharing) {
    try {
        Directory directory;
        e::PlanningHeapHost heap;
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto root = util::ThreadContext::bind_root(); test::initialize_planner_conf();
            project_filter_stage_contract(directory);
        });
        heap.close();
        directory.success = true;
    } catch (const std::exception &error) { ADD_FAILURE() << error.what(); }
}

TEST(NativeReadSession, AdaptiveInputsOwnershipAcrossCollection) {
    try {
        Directory directory;
        adaptive_inputs_lifetime(directory);
        directory.success=true;
    } catch(const std::exception &error) { ADD_FAILURE() << error.what(); }
}

TEST(NativeReadSession, CacheStatisticsEstimationAndReadBoundaries) {
    try {
        Directory directory;
        e::PlanningHeapHost heap;
        heap.invoke([&](e::PlanningOwnerAccess &) {
            auto root=util::ThreadContext::bind_root(); test::initialize_planner_conf();
            cache_statistics_boundaries(directory);
        });
        heap.close();
        directory.success=true;
    } catch(const std::exception &error) { ADD_FAILURE() << error.what(); }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
