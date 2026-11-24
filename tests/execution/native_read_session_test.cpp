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
#include "cspark/cli/native_read_session.hpp"
#include "cspark/execution/experimental_methods.hpp"
#include "cspark/spark_task/native_rdd.hpp"
#include "cspark/native_planning/fixed_scan.hpp"
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/plans/logical/basic_logical_operators.hpp"
#include "cspark/catalyst/plans/logical/local_relation.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/table/parquet.hpp"
#include "cspark/storage/storage.hpp"
#include "cspark/executor/executor.hpp"
#include "cspark/rdd/thread_context.hpp"
#include "../rdd/context_fixture.hpp"
#include "../catalyst/planner_conf_fixture.hpp"
#include <unistd.h>
#include <algorithm>
#include <atomic>
#include <cstdlib>
#include <iostream>
#include <mutex>
#include <thread>
namespace {
using namespace cspark;
namespace c = catalyst;
namespace e = execution;
namespace d = duckdb;
namespace fs = std::filesystem;
using LP = c::LogicalPlan::Ptr;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("NativeReadSession required refusal was not preserved");
}
struct Directory {
    fs::path path; bool success = false;
    Directory() {
        auto pattern = (fs::temp_directory_path()/"cspark-native-rdd-XXXXXX").string();
        if (!mkdtemp(pattern.data())) throw std::runtime_error("native RDD fixture directory"); path = pattern;
    }
    ~Directory() {
        if (success) { std::error_code error; fs::remove_all(path,error); }
        else std::cerr << "native RDD fixture retained: " << path << '\n';
    }
};
class SparkHost final : public test::RDDProvenanceContext {
public: int32_t new_rdd_id() override { return next_++; }
private: std::atomic<int32_t> next_{0};
};
class Context : public TaskContextImpl {
public:
    Context(int32_t partition, int32_t count) : TaskContextImpl(1,0,partition,700+partition,0,count,{},
        std::make_shared<LocalProperties>(),{},{},1) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override { throw std::logic_error("no fixture metrics service"); }
    void register_accumulator(std::shared_ptr<util::AccumulatorV2Node>) override { throw std::logic_error("no fixture accumulator service"); }
};
struct Trace {
    std::atomic<int> compilations{0}, executors{0}, leases{0}, live_leases{0}, resolutions{0};
    std::atomic<bool> lease_closed_while_active{false}, fail_compile{false}, fail_lease{false};
    std::mutex mutex;
    std::vector<std::weak_ptr<DuckDBExecutor>> engines;
};
class CompileSession final : public NativeRDDCompileSession {
public:
    CompileSession() : database_(nullptr), connection_(database_) {}
    d::Connection &connection() override { return connection_; }
private: d::DuckDB database_; d::Connection connection_;
};
class Lease final : public NativeRDDInputLease {
public:
    Lease(std::vector<std::string> uris, std::shared_ptr<DuckDBExecutor> executor, std::shared_ptr<Trace> trace)
        : uris_(std::move(uris)), executor_(std::move(executor)), trace_(std::move(trace)), storage_(*executor_, uris_) {
        ++trace_->leases; ++trace_->live_leases;
    }
    ~Lease() {
        // This real engine query fails if the preceding native stream is still
        // active. The lease must be released only after inner iterator closure.
        try { executor_->query("SELECT 1"); } catch (...) { trace_->lease_closed_while_active = true; }
        --trace_->live_leases;
    }
    std::string resolve_selected_uri(const std::string &uri) override {
        check(std::find(uris_.begin(),uris_.end(),uri) != uris_.end(), "lease received an unselected URI");
        ++trace_->resolutions; return storage_.location(uri);
    }
private:
    const std::vector<std::string> uris_;
    const std::shared_ptr<DuckDBExecutor> executor_;
    const std::shared_ptr<Trace> trace_;
    StorageScanSession storage_;
};
class Services final : public NativeRDDTaskServices {
public:
    Services(fs::path root, std::shared_ptr<Trace> trace)
        : root_(std::move(root)), trace_(std::move(trace)), context_(std::make_shared<SparkHost>()) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        ++trace_->compilations;
        if (trace_->fail_compile.exchange(false)) throw std::runtime_error("actual compile service failure");
        return std::make_unique<CompileSession>();
    }
    std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &context) const override {
        check(context.partition_id() >= 0, "executor requires its actual attempt context");
        return std::make_unique<DuckDBExecutor>((root_/std::to_string(trace_->executors++)).string());
    }
    std::unique_ptr<NativeRDDInputLease> open_input_lease(const std::vector<std::string> &uris,
            std::shared_ptr<DuckDBExecutor> executor) const override {
        if (trace_->fail_lease.exchange(false)) throw std::runtime_error("actual input lease failure");
        { std::lock_guard<std::mutex> lock(trace_->mutex); trace_->engines.push_back(executor); }
        return std::make_unique<Lease>(uris,std::move(executor),trace_);
    }
private:
    const fs::path root_;
    const std::shared_ptr<Trace> trace_;
    const std::shared_ptr<SparkHost> context_;
};
class Hints final : public c::HintErrorHandler {
public:
    void hint_not_recognized(const std::string &,const std::vector<c::Expression::Ptr> &) override { throw std::logic_error("unexpected hint"); }
    void hint_relations_not_found(const std::string &,const std::vector<std::any> &,const std::set<std::vector<std::string>> &) override { throw std::logic_error("unexpected hint"); }
    void join_not_found_for_join_hint(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
    void join_hint_not_supported(const c::HintInfo &,const std::string &) override { throw std::logic_error("unexpected hint"); }
    void hint_overridden(const c::HintInfo &) override { throw std::logic_error("unexpected hint"); }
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
public:
    mutable int namespace_calls = 0;
    std::string get_current_database() const override { ++namespace_calls; throw c::UnsupportedAnalysisPath("fixture has no namespace"); }
    void set_current_database(const std::string &) override { throw c::UnsupportedAnalysisPath("fixture has no namespace mutation"); }
    void set_current_database_with_name_check(const std::string &, const std::function<void(const std::string &)> &) override {
        throw c::UnsupportedAnalysisPath("fixture has no namespace mutation");
    }
};
class Plugin final : public c::CatalogPlugin {
public:
    void initialize(std::string, c::CaseInsensitiveStringMap) override { throw c::UnsupportedMetadataOperation("fixture plugin is not initialized by read"); }
    std::string name() const override { return "spark_catalog"; }
    std::vector<std::string> default_namespace() const override { throw c::UnsupportedMetadataOperation("fixture has no default namespace"); }
};
class Diagnostics final : public NativeReadAnalysisDiagnostics {
public:
    mutable int calls = 0;
    mutable int64_t query_id = -1;
    mutable std::exception_ptr error;
    mutable std::weak_ptr<const NativeReadSession> observed_session;
    mutable std::weak_ptr<sql::internal::SQLConf> observed_conf;
    bool fail = false;
    void analysis_error(const e::QueryExecution &query, std::exception_ptr value) const override {
        ++calls; query_id = query.id(); error = std::move(value);
        observed_session = NativeReadSession::active_session();
        observed_conf = sql::internal::SQLConf::get();
        if (fail) throw std::runtime_error("actual diagnostic owner failure");
    }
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
    std::shared_ptr<d::Connection> connection = std::make_shared<d::Connection>(database);
    std::shared_ptr<Catalog> catalog = std::make_shared<Catalog>();
    std::shared_ptr<c::CatalogManager> manager = std::make_shared<c::CatalogManager>(std::make_shared<Plugin>(), catalog);
    std::shared_ptr<Hints> hints = std::make_shared<Hints>();
    std::shared_ptr<sql::internal::SQLConf> conf = test::initialize_planner_conf();
    std::shared_ptr<sql::ExperimentalMethods> extensions = std::make_shared<sql::ExperimentalMethods>();
    std::shared_ptr<Trace> trace = std::make_shared<Trace>();
    std::shared_ptr<Services> tasks;
    std::shared_ptr<Diagnostics> diagnostics = std::make_shared<Diagnostics>();
    explicit Owner(const fs::path &root) : tasks(std::make_shared<Services>(root, trace)) { configure(conf); }
    NativeReadSession::Ptr session(NativeReadCachePolicy policy = NativeReadCachePolicy::DisabledRegistration) {
        NativeReadSessionOptions options;
        options.planner.join_selection.join_selection.num_shuffle_partitions = 2;
        return NativeReadSession::create(connection, manager, hints, conf, extensions, tasks, diagnostics, policy, options);
    }
};
LP input(const TableDefinition &fixed, const std::shared_ptr<std::atomic<int>> &splits) {
    BoundRelation descriptor{9,"orders","o",fixed};
    descriptor.definition.files.clear(); descriptor.definition.object_uris.clear();
    descriptor.definition.file_statistics.clear(); descriptor.definition.file_row_groups.clear();
    auto provider = make_native_fixed_read_builder({{"orders",fixed}}, [splits](physical::SourcePartitionDomain domain) {
        ++*splits; auto parts = physical::fixed_source_domain_partitions(domain);
        for (auto &part : parts) part.id = 70 + part.id*9;
        return parts;
    });
    auto table = std::make_shared<NativeQueryTable>(descriptor, provider);
    auto source = c::DataSourceV2Relation::create(table);
    auto columns = source->output();
    auto filter = std::make_shared<c::Filter>(std::make_shared<c::IsNotNull>(columns[0]), source);
    return std::make_shared<c::Project>(c::Project::ProjectList{
        std::make_shared<c::Alias>(columns[1],"duplicate"), std::make_shared<c::Alias>(columns[0],"duplicate"),
        std::make_shared<c::Alias>(columns[0],"duplicate")}, filter);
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
    auto splits = std::make_shared<std::atomic<int>>(0);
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
    check(*splits == 0 && prepared->output().size() == 3, "original preparation does not split/read source");
    auto rdd = query->to_rdd();
    check(rdd == query->to_rdd() && rdd->get_num_partitions() == 3 && *splits == 1,
        "original QueryExecution and SQLExecutionRDD publish one actual three-part lineage");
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
    check(rows == expected && owner.trace->compilations == 3 && owner.trace->executors == 3 &&
        owner.trace->live_leases == 0 && !owner.trace->lease_closed_while_active,
        "Session composition changed native values, duplicates, NULLs, tasks or input lifetime");
    check(owner.catalog->namespace_calls == 0, "fully bound read never fabricates or requests namespace metadata");
    check(!NativeReadSession::active_session(), "all QueryExecution activation scopes restored no active Session");
}
void scopes_and_owners(const Directory &directory) {
    Owner owner(directory.path/"scope-tasks");
    auto session = owner.session();
    auto nested_conf = std::make_shared<sql::internal::SQLConf>(); configure(nested_conf);
    NativeReadSessionOptions options;
    auto nested = NativeReadSession::create(owner.connection, owner.manager, owner.hints, nested_conf, owner.extensions,
        owner.tasks, owner.diagnostics, NativeReadCachePolicy::DisabledRegistration, options);
    const auto previous_conf = sql::internal::SQLConf::get();
    check(!NativeReadSession::active_session(), "root starts without an invented default Session");
    {
        auto active = session->activate();
        check(NativeReadSession::active_session() == session && sql::internal::SQLConf::get() == owner.conf,
            "activation uses actual Session and ExistingScope SQLConf");
        try {
            auto inside = nested->activate();
            check(NativeReadSession::active_session() == nested && sql::internal::SQLConf::get() == nested_conf,
                "nested Session activates its actual configuration");
            throw std::runtime_error("scope probe");
        } catch (const std::runtime_error &) {}
        check(NativeReadSession::active_session() == session && sql::internal::SQLConf::get() == owner.conf,
            "exceptional nested exit restores exact prior Session and SQLConf");
    }
    check(!NativeReadSession::active_session() && sql::internal::SQLConf::get() == previous_conf,
        "outer exit restores original source configuration scope");
    std::exception_ptr missing_bootstrap;
    std::thread foreign([&] { try { session->activate(); } catch (...) { missing_bootstrap = std::current_exception(); } });
    foreign.join(); check(bool(missing_bootstrap), "foreign thread cannot silently bootstrap a Session Context");
    std::weak_ptr<NativeReadSession> weak = nested;
    auto retained_scope = nested->activate(); nested.reset();
    check(!weak.expired(), "active scope strongly owns Session");
    retained_scope.reset(); check(weak.expired(), "inactive Session is released without an activation cycle");
    auto query = session->execute_plan(std::make_shared<c::OneRowRelation>());
    auto error = std::make_exception_ptr(c::AnalysisException("SESSION_TEST", "42000", {}, {}, "diagnostic probe"));
    session->analysis_error(*query, error);
    check(owner.diagnostics->calls == 1 && owner.diagnostics->query_id == query->id() && owner.diagnostics->error == error &&
        owner.diagnostics->observed_session.lock() == session && owner.diagnostics->observed_conf.lock() == owner.conf,
        "diagnostic owner receives actual query identity and exception inside that query Session and SQLConf");
    check(!NativeReadSession::active_session() && sql::internal::SQLConf::get() == previous_conf,
        "successful diagnostics restores the caller with no active Session");
    {
        auto outer_session = NativeReadSession::create(owner.connection, owner.manager, owner.hints, nested_conf,
            owner.extensions, owner.tasks, owner.diagnostics, NativeReadCachePolicy::DisabledRegistration, options);
        auto outer = outer_session->activate();
        session->analysis_error(*query, error);
        check(owner.diagnostics->observed_session.lock() == session && owner.diagnostics->observed_conf.lock() == owner.conf &&
            NativeReadSession::active_session() == outer_session && sql::internal::SQLConf::get() == nested_conf,
            "diagnostic activation restores a different outer Session and SQLConf after success");
        owner.diagnostics->fail = true;
        bool callback_failed = false;
        try { session->analysis_error(*query, error); }
        catch (const std::runtime_error &failure) {
            check(std::string(failure.what()) == "actual diagnostic owner failure", "diagnostic failure identity is preserved");
            callback_failed = true;
        }
        owner.diagnostics->fail = false;
        check(callback_failed && owner.diagnostics->observed_session.lock() == session &&
            owner.diagnostics->observed_conf.lock() == owner.conf && NativeReadSession::active_session() == outer_session &&
            sql::internal::SQLConf::get() == nested_conf,
            "throwing diagnostic owner restores exact outer Session and configuration without swallowing its error");
        auto invalid_query = session->execute_plan(std::make_shared<c::Filter>(
            std::make_shared<c::Literal>(d::Value::INTEGER(1)), std::make_shared<c::OneRowRelation>()));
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
                owner.diagnostics->query_id == invalid_query->id() && owner.diagnostics->observed_session.lock() == session &&
                owner.diagnostics->observed_conf.lock() == owner.conf && NativeReadSession::active_session() == outer_session &&
                sql::internal::SQLConf::get() == nested_conf,
                "real QueryExecution analysis failure reports per assert with query scope and restores caller");
        }
    }
    check(!NativeReadSession::active_session() && sql::internal::SQLConf::get() == previous_conf,
        "analysis error reporting leaves no Session or configuration scope behind");
    const auto calls_before_null = owner.diagnostics->calls;
    rejects<std::invalid_argument>([&] { session->analysis_error(*query, {}); });
    check(owner.diagnostics->calls == calls_before_null && !NativeReadSession::active_session() &&
        sql::internal::SQLConf::get() == previous_conf, "null diagnostic failure is rejected before activation or callback");
    rejects<e::UnsupportedQueryExecutionPath>([&] { owner.session(static_cast<NativeReadCachePolicy>(99)); });
    rejects<std::invalid_argument>([&] { NativeReadSession::create(owner.connection, owner.manager, owner.hints, owner.conf,
        owner.extensions, owner.tasks, {}, NativeReadCachePolicy::DisabledRegistration, options); });
    rejects<c::UnsupportedOptimizerPath>([&] { session->use_cached_data(std::make_shared<c::Distinct>(std::make_shared<c::OneRowRelation>())); });
    auto streaming = std::make_shared<c::LocalRelation>(c::LogicalPlan::Attributes{}, nullptr, true);
    rejects<e::UnsupportedQueryExecutionPath>([&] { session->check_for_batch(streaming); });
    // QueryExecution owns Session strongly after the caller releases it.
    std::weak_ptr<d::Connection> native_owner = owner.connection;
    owner.connection.reset();
    check(!native_owner.expired(), "Session strongly owns its actual compilation connection");
    weak = session; session.reset(); check(!weak.expired(), "QueryExecution retains its actual Session owner");
    query.reset(); check(weak.expired() && native_owner.expired(),
        "Session and its native connection are released after QueryExecution and scopes leave");
}
} // namespace
int main() {
    try {
        auto root = util::ThreadContext::bind_root();
        Directory directory; actual_query_execution(directory); scopes_and_owners(directory);
        directory.success = true;
        std::cout << "Native read Session original QueryExecution composition contracts passed\n";
    } catch (const std::exception &error) { std::cerr << error.what() << '\n'; return 1; }
}
