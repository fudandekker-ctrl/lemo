#include "lemo/cli/query_preparation.hpp"
#include "lemo/duckdb/projection.hpp"
#include "lemo/plan/projection_transfer.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/cli/sql_execution.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/query/query_error.hpp"
#include "lemo/runtime_filter/program.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/common/environment.hpp"
#include "native_result_budget.hpp"
#include "native_result_recipe.hpp"
#include <algorithm>
#include <mutex>
#include <string_view>
#include <stdexcept>
#include <utility>

namespace lemo {
namespace {
// Bind to the enumerated read, not to a reconstructed whole-table snapshot.
// A warm NDV sample may already own the exact same file bag.
void attach_manifest_costs(const std::map<std::string, MetadataRead> &reads, const TableCatalog &fixed,
                           FixedCostCatalog &costs) {
    for (const auto &[name, read] : reads) {
        if (read.manifest_columns.empty() || !read.selected_file_rows || read.files.empty()) continue;
        const auto source = fixed.find(name);
        if (source == fixed.end() || source->second.statistics || source->second.schema != read.schema) continue;
        auto [it, inserted] = costs.try_emplace(name);
        auto &input = it->second;
        if (inserted) {
            input.snapshot = {read.table_id, read.revision, read.metadata, read.snapshot};
            input.rows = *read.selected_file_rows;
            input.files = read.files;
        } else if (input.snapshot.table_id != read.table_id || input.snapshot.catalog_revision != read.revision ||
                   input.snapshot.metadata_uri != read.metadata || input.snapshot.snapshot_id != read.snapshot ||
                   input.files != read.files || input.rows != *read.selected_file_rows) continue;
        for (const auto &column : read.manifest_columns) {
            const auto field = std::find_if(read.schema.begin(), read.schema.end(),
                [&](const auto &f) { return f.id == column.field_id; });
            if (field != read.schema.end())
                input.manifest.push_back({field->id, field->type, column.null_count, column.minimum, column.maximum});
        }
    }
}

// One cache belongs to one compiler with frozen application options. Match
// full value inputs after authorization and pinning, including the ordered
// file bag. Path equality must not normalize repeated separators.
struct ReadKey {
    std::string principal, encoded;
    uint32_t partitions;
    sql::internal::SQLConf::Entries settings;
    TableCatalog tables;
    // Ordered like TableCatalog. Empty vectors preserve sources without evidence.
    std::vector<std::vector<FixedColumnCosts::ManifestColumn>> manifest;
    static bool stats(const TableStatistics &a, const TableStatistics &b) {
        return a.rows == b.rows && a.data_bytes == b.data_bytes &&
            a.rows_known == b.rows_known && a.data_bytes_known == b.data_bytes_known &&
            a.columns.empty() && b.columns.empty() &&
            a.column_evidence.origin == b.column_evidence.origin &&
            a.column_evidence.unavailable == b.column_evidence.unavailable;
    }
    bool matches(const ReadKey &b) const {
        if (principal != b.principal || partitions != b.partitions || encoded != b.encoded ||
                settings != b.settings || tables.size() != b.tables.size() || manifest != b.manifest) return false;
        for (const auto &[name, l] : tables) {
            auto i = b.tables.find(name);
            if (i == b.tables.end()) return false;
            const auto &r = i->second;
            const auto &x = *l.snapshot, &y = *r.snapshot;
            if (x.table_id != y.table_id || x.catalog_revision != y.catalog_revision ||
                    x.metadata_uri != y.metadata_uri || x.snapshot_id != y.snapshot_id ||
                    l.empty_source != r.empty_source || l.files.size() != r.files.size() ||
                    !std::equal(l.files.begin(), l.files.end(), r.files.begin(),
                        [](const auto &p, const auto &q) { return p.native() == q.native(); }) ||
                    l.object_uris != r.object_uris ||
                    l.schema != r.schema || l.parquet_read_schema != r.parquet_read_schema ||
                    l.selected_file_rows != r.selected_file_rows || l.statistics.has_value() != r.statistics.has_value() ||
                    (l.statistics && !stats(*l.statistics, *r.statistics)) ||
                    l.file_statistics.size() != r.file_statistics.size()) return false;
            auto j = r.file_statistics.begin();
            for (const auto &[key, s] : l.file_statistics) {
                if (key != j->first || !stats(s, j->second)) return false;
                ++j;
            }
        }
        return true;
    }
    static bool pure(const Expression &expression) {
        if (!expression) return true;
        if (expression->kind == ExpressionKind::Scalar)
            return expression->name == "__lemo_native_aggregate" && expression->integer > 0 &&
                expression->children.empty() && !expression->relation_id && !expression->column_id;
        for (const auto &child : expression->children) if (!pure(child)) return false;
        return true;
    }
    static std::optional<ReadKey> capture(const NativeQuery &plan, const TableCatalog &fixed,
            const std::string &principal, uint32_t partitions, const sql::internal::SQLConf &conf,
            const FixedCostCatalog &costs) {
        if (principal.size() > 1024 || partitions > 64) return {};
        if (!plan.relational || fixed.empty() || fixed.size() > 32 || plan.native_blocks.size() > 32) return {};
        for (const auto &b : plan.native_blocks) {
            if (b.recursive || !b.subqueries.empty() || b.project_set_size() || !b.windows.empty() ||
                    b.is_cte_definition() || !pure(b.filter) || !pure(b.having) ||
                    !pure(b.limit_expression) || !pure(b.offset_expression)) return {};
            for (const auto &join : b.joins) if (!pure(join.condition)) return {};
            for (const auto &p : b.projections) if (!pure(p.expression)) return {};
            for (const auto &o : b.order) if (!pure(o.expression)) return {};
            for (const auto &g : b.groups) if (!pure(g)) return {};
            for (const auto &d : b.distinct_on) if (!pure(d)) return {};
            for (const auto &a : b.aggregates) {
                if (!pure(a.filter)) return {};
                for (const auto &arg : a.arguments) if (!pure(arg)) return {};
            }
            for (const auto &input : b.inputs)
                if (input.sample || input.lateral || input.kind != NativeQueryInputKind::Existing) return {};
        }
        native_result_stage_detail::Budget budget(128 * 1024);
        auto settings = conf.get_all_confs();
        if (!budget.charge(settings.size(), sizeof(sql::internal::SQLConf::Entries::value_type)) ||
                !budget.charge(fixed.size(), sizeof(TableCatalog::value_type))) return {};
        for (const auto &[name, value] : settings)
            if (!budget.charge(name.size()) || !budget.charge(value.size())) return {};
        decltype(manifest) summaries;
        for (const auto &[name, source] : fixed) {
            const auto &snapshot = source.snapshot;
            if (!snapshot || snapshot->table_id.empty() || snapshot->metadata_uri.empty() ||
                    !source.file_row_groups.empty() || source.files.size() > 256 ||
                    source.object_uris.size() > 256 - source.files.size() ||
                    (source.statistics && !source.statistics->columns.empty()) ||
                    source.file_statistics.size() > 256 || !budget.charge(name.size()) ||
                    !budget.charge(snapshot->metadata_uri.size()) || !budget.charge(snapshot->table_id.size()) ||
                    !budget.array(source.files) || !budget.array(source.object_uris) ||
                    !budget.schema(source.schema) || !budget.schema(source.parquet_read_schema) ||
                    !budget.charge(source.file_statistics.size(), sizeof(decltype(source.file_statistics)::value_type)))
                return {};
            for (const auto &path : source.files)
                if (!budget.charge(path.native().size())) return {};
            for (const auto &uri : source.object_uris)
                if (!budget.charge(uri.size())) return {};
            for (const auto &[path, statistics] : source.file_statistics)
                if (!statistics.columns.empty() || !budget.charge(path.size())) return {};
            if (!costs.empty()) {
                if (!budget.charge(sizeof(decltype(summaries)::value_type))) return {};
                summaries.emplace_back();
                const auto found = costs.find(name);
                if (found == costs.end()) continue;
                const auto &cost = found->second;
                if (!cost.columns.empty() || !matches_cost_input(source, cost) || !budget.array(cost.manifest)) return {};
                summaries.back() = cost.manifest;
            }
        }
        std::string encoded;
        try {
            encoded = encode_native_query(plan);
        } catch (const std::invalid_argument &) {
            // The optional key must not impose wire limits on local compilation.
            return {};
        }
        if (encoded.size() > 64 * 1024) return {};
        return ReadKey{principal, std::move(encoded), partitions, std::move(settings), fixed, std::move(summaries)};
    }
};

} // namespace

class ScopedQueryCompiler::ReadPlans {
    struct Entry { ReadKey key; std::shared_ptr<const NativeResultRecipe> recipe; };
    static constexpr size_t capacity = 16;
    std::mutex mutex_;
    std::vector<std::shared_ptr<const Entry>> entries_;
public:
    std::shared_ptr<const NativeResultRecipe> find(const ReadKey &key) {
        std::lock_guard lock(mutex_);
        for (const auto &entry : entries_)
            if (entry->key.matches(key)) return entry->recipe;
        return {};
    }
    void insert(ReadKey key, std::shared_ptr<const NativeResultRecipe> recipe) {
        auto next = std::make_shared<const Entry>(Entry{std::move(key), std::move(recipe)});
        // Release an evicted definition only after dropping the mutex.
        std::shared_ptr<const Entry> retired;
        std::lock_guard lock(mutex_);
        for (const auto &entry : entries_) if (entry->key.matches(next->key)) return;
        if (entries_.size() == capacity) {
            retired = std::move(entries_.front());
            entries_.erase(entries_.begin());
        }
        entries_.push_back(std::move(next));
    }
};

namespace {
void require(bool ok, const std::string &message) {
    if (!ok) throw std::invalid_argument(message);
}

void bind_independent_partition_pruning(NativeReadQueryPreparation &preparation,
        const TableCatalog &fixed, const PartitionFileSelectors &selectors) {
    const auto &conf = *preparation.conf;
    log_planning_decision("planning", "dynamic_pruning_policy", [&](LogRecord &record) {
        record.field("dynamic_partition_pruning", conf.dynamic_partition_pruning_enabled() ? "on" : "off")
            .field("query_dpp_reuse_broadcast_only", conf.dynamic_partition_pruning_reuse_broadcast_only() ? "on" : "off")
            .field("query_exchange_reuse_enabled", conf.exchange_reuse_enabled() ? "on" : "off")
            .field("use_stats", conf.dynamic_partition_pruning_use_stats() ? "on" : "off")
            .field("fallback_filter_ratio", std::to_string(conf.dynamic_partition_pruning_fallback_filter_ratio()))
            .field("file_selectors", uint64_t(selectors.size()));
    });
    if (!preparation.conf->dynamic_partition_pruning_enabled() ||
            preparation.conf->dynamic_partition_pruning_reuse_broadcast_only() ||
            preparation.conf->exchange_reuse_enabled()) return;
    NativeFixedPartitionCatalog partition_values;
    for (const auto &[name, table] : fixed) {
        if (!table.snapshot) continue;
        const auto &snapshot = *table.snapshot;
        const auto match = selectors.find({snapshot.table_id, snapshot.metadata_uri});
        if (match == selectors.end() || !match->second.snapshot || !match->second.file_values) continue;
        const auto &pinned = *match->second.snapshot;
        if (pinned.catalog_revision != snapshot.catalog_revision || pinned.snapshot_id != snapshot.snapshot_id ||
                pinned.table_id != snapshot.table_id || pinned.metadata_uri != snapshot.metadata_uri) continue;
        partition_values.emplace(name,
            NativeFixedPartitionValues{match->second.field_id, pinned, *match->second.file_values});
    }
    preparation.configure = [configure = std::move(preparation.configure),
            partition_values = std::move(partition_values)](execution::PlanningOwnerAccess &access) mutable {
        auto configuration = configure(access);
        configuration.fixed_partition_values = std::move(partition_values);
        return configuration;
    };
}

class FixedCacheReadFallback final : public CacheReadFallback {
public:
    using Compiler = std::function<CompiledQuery(const PlanningCheck &, PlanningJobExecutor &)>;

    FixedCacheReadFallback(std::vector<SourceSnapshot> snapshots, Compiler compile)
        : snapshots_(std::move(snapshots)), compile_(std::move(compile)) {}

    const std::vector<SourceSnapshot> &fixed_snapshots() const override { return snapshots_; }

    CompiledQuery compile(const PlanningCheck &check, PlanningJobExecutor &jobs) const override {
        return compile_(check, jobs);
    }

private:
    std::vector<SourceSnapshot> snapshots_;
    Compiler compile_;
};
}
void bind_broadcast_scan_preparation(NativeReadCompilationResult &lowered,
        const PartitionFileSelectors &selectors, bool dynamic_pruning, const NativeOptimizerOptions &optimizer) {
    std::vector<runtime_filter::Binding> bindings;
    if (dynamic_pruning) {
        for (const auto &candidate : lowered.partition_pruning) {
            const auto selector = selectors.find({candidate.snapshot.table_id, candidate.snapshot.metadata_uri});
            if (selector == selectors.end() || selector->second.field_id != candidate.field ||
                !selector->second.snapshot ||
                selector->second.snapshot->catalog_revision != candidate.snapshot.catalog_revision ||
                selector->second.snapshot->snapshot_id != candidate.snapshot.snapshot_id) continue;
            bindings.push_back({candidate.build_stage, candidate.build_port, candidate.build_column,
                candidate.scan_stage, candidate.scan_port, 0, selector->second, candidate.exchange});
        }
    }
    // File pruning has its own policy and first claim on the bounded
    // preparation budget. A disabled row rule cannot remove its bindings.
    const auto rule = optimizer.rules.find(NativeOptimizerRule::RuntimeFilter);
    const auto file_count = bindings.size();
    const bool enabled = rule == optimizer.rules.end() || rule->second;
    if (enabled) {
        for (const auto &candidate : lowered.row_filters) {
            if (bindings.size() >= 16) break;
            bindings.push_back({candidate.build_stage, candidate.build_port, candidate.build_column,
                candidate.scan_stage, candidate.scan_port, candidate.scan_column, {}, candidate.exchange});
        }
    }
    log_planning_decision("planning", "broadcast_scan_preparation", [&](LogRecord &record) {
        record.field("runtime_filter", enabled ? "on" : "off")
            .field("row_candidates", uint64_t(lowered.row_filters.size()))
            .field("row_bindings", uint64_t(bindings.size() - file_count))
            .field("partition_bindings", uint64_t(file_count));
    });
    lowered.query.preparation = runtime_filter::make_preparation(std::move(bindings));
}

std::vector<SourceBinding> describe_source_bindings(const FixedSourceResolver &resolve,
    const std::function<void(const std::string &)> &authorize, const std::vector<std::string> &names,
    const std::string &principal, const PlanningCheck &check) {
    if(check)check();
    authorize(principal);
    std::vector<SourceBinding> bindings;
    for(const auto &name:names) {
        if(check)check();
        auto table=resolve(name,{},SourceAccess::Describe,{}, {},false,{},nullptr,check);
        if(check)check();
        bindings.push_back(source_binding(name,table));
    }
    return bindings;
}

FixedQuerySources::FixedQuerySources(FixedSourceResolver resolve,
    std::function<void(const std::string &)> authorize,
    bool iceberg_partition_pruning, bool iceberg_join_partition_pruning)
    : metadata_reads_(resolve.uses_metadata_reads()),
      authorize_(std::move(authorize)),
      resolve_([resolve = std::move(resolve),
            iceberg_partition_pruning, iceberg_join_partition_pruning]
        (Input input, lemo::SourceAccess access,
         const lemo::PlanningCheck &check_cancelled, const std::shared_ptr<lemo::MetadataReadScope> &scope,
         std::optional<lemo::MetadataIntegerEquality> delete_equality, bool master_scan, PartitionFileSelectors *selectors,
         std::map<std::string, MetadataRead> *observed) {

                const auto log_policy = [&](size_t domain_sources) {
                    if (!master_scan) return;
                    log_planning_decision("planning", "iceberg_pruning_policy", [&](LogRecord &record) {
                        record.field("query_iceberg_partition_pruning_enabled", iceberg_partition_pruning ? "on" : "off")
                            .field("query_iceberg_join_partition_pruning_enabled", iceberg_join_partition_pruning ? "on" : "off")
                            .field("domain_sources", uint64_t(domain_sources));
                    });
                };
                if (const auto *projection = std::get_if<ProjectionInput>(&input)) {
                    const auto &source = projection->source;
                    require(bool(scope) && source.definition.snapshot.has_value(), "projection requires a pinned source");
                    auto pruning = !master_scan || iceberg_partition_pruning ?
                        projection_prunings(projection->shape, source, projection->right, master_scan,
                            iceberg_join_partition_pruning) : ProjectionPrunings{};
                    log_policy(pruning.size());
                    TableCatalog fixed;
                    for (const auto *side : {&source, projection->right}) {
                        if (!side) continue;
                        require(side->definition.snapshot.has_value(), "missing projection snapshot");
                        check_cancelled();
                        const auto &filters = pruning[side->table];
                        auto table = resolve(side->table, side->definition.snapshot, SourceAccess::Read, scope,
                            filters.equality, master_scan, filters.partitions, nullptr, check_cancelled, observed);
                        require(fixed.emplace(side->table, std::move(table)).second, "duplicate projection source");
                    }
                    check_cancelled();
                    return fixed;
                }
                const auto &plan = std::get<std::reference_wrapper<const NativeQuery>>(input).get();
                auto equality = delete_equality;
                const auto per_source = master_scan && iceberg_partition_pruning ?
                    scan_partition_domains(plan, iceberg_join_partition_pruning) : ScanDomains{};
                log_policy(per_source.size());
                const lemo::IcebergPartitionDomains no_partitions;
                if (!master_scan && !equality && access == lemo::SourceAccess::Read)
                    equality = lemo::fixed_source_integer_equality(plan);
                return lemo::resolve_native_sources(plan,[&](const auto &name,const auto &snapshot) {
                    const auto pruning = per_source.find(name);
                    return resolve(name,snapshot,access,scope,snapshot ? equality : std::nullopt,master_scan,
                                   pruning == per_source.end() ? no_partitions : pruning->second,
                                   master_scan && iceberg_partition_pruning && iceberg_join_partition_pruning ? selectors : nullptr,
                                   check_cancelled, observed);
                },check_cancelled);
        }) {}

TableCatalog FixedQuerySources::operator()(const NativeQuery &plan, const std::string &principal,
    SourceAccess access, const PlanningCheck &check_cancelled, const std::shared_ptr<MetadataReadScope> &scope,
    std::optional<MetadataIntegerEquality> delete_equality, bool master_scan, PartitionFileSelectors *selectors,
    std::map<std::string, MetadataRead> *observed) const {
    if (check_cancelled) check_cancelled();
    authorize_(principal);
    return resolve_(std::cref(plan), access, check_cancelled, scope, delete_equality, master_scan, selectors, observed);
}

ScopedQueryCompiler::ScopedQueryCompiler(std::shared_ptr<MetadataReadManager> read_manager,
    std::map<std::string, std::string> catalog_tables, ManagedTarget managed_target,
    std::shared_ptr<NativePlanningRuntime> planning_runtime,
    std::shared_ptr<NativeReadPlanningApplication> spark_read_application,
    FixedQuerySources fixed_sources, ScopedQueryCompilerOptions options)
    : read_manager_(std::move(read_manager)), catalog_tables_(std::move(catalog_tables)),
      managed_target_(std::move(managed_target)), application_(std::move(spark_read_application)),
      fixed_sources_(std::move(fixed_sources)), options_(std::move(options)), runtime_(std::move(planning_runtime)) {
    const auto setting = get_environment("LEMO_MASTER_READ_PLAN_REUSE_ENABLED");
    if (!setting || std::string_view(setting) != "0") read_plans_ = std::make_shared<ReadPlans>();
}

NativePlanningOptions ScopedQueryCompiler::planning_options() const {
    auto result = native_entry_options(options_.strategy, options_.native_optimizer);
    result.runtime = runtime_;
    result.source_row_group_splitting = options_.source.row_group_splitting;
    result.source_small_file_packing = options_.source.small_file_packing;
    result.source_partition_bytes = options_.source.partition_bytes;
    result.source_file_open_cost_bytes = options_.source.file_open_cost_bytes;
    result.auto_broadcast = options_.auto_broadcast;
    result.adaptive_broadcast = options_.adaptive_broadcast;
    result.adaptive_skew = options_.adaptive_skew;
    result.state_aggregates = options_.state_aggregates;
    result.reuse_hash_partitioning = options_.reuse_hash_partitioning;
    result.exchange_reuse = options_.exchange_reuse;
    result.adaptive_coalesce = options_.adaptive_coalesce;
    result.auto_broadcast_threshold_bytes = options_.auto_broadcast_threshold_bytes;
    result.non_equi_broadcast_max_rows = options_.non_equi_broadcast_max_rows;
    return result;
}

namespace {
std::function<void()> publication_observer(const ScopedQueryCompilerOptions::Observe &observe,
        const ReadStatisticsInput &input, const TableCatalog &fixed, const std::string &principal) {
    if (!observe) return {};
    try { return observe(input, fixed, principal); }
    catch (...) { return {}; } // Optional statistics cannot fail planning.
}
} // namespace

struct ScopedProjectionRead::State {
    std::shared_ptr<MetadataReadManager> manager;
    std::shared_ptr<MetadataReadScope> scope;
    std::shared_ptr<NativeReadPlanningApplication> application;
    std::shared_ptr<const BoundProjectionRead> input;
    ScopedQueryCompilerOptions::Observe observe;
    ScopedQueryCompilerOptions::Lookup lookup;
    std::map<std::string, MetadataRead> reads;
    std::string principal;
    TableCatalog fixed;
    NativePlanningOptions options;
    uint32_t partitions;

    ~State() {
        if (scope) scope->finish(false);
    }
};

ScopedProjectionRead::ScopedProjectionRead(std::unique_ptr<State> state) : state_(std::move(state)) {}
ScopedProjectionRead::~ScopedProjectionRead() = default;

bool ScopedQueryCompiler::allows_shared_join() const {
    return planning_options().allows_shared_join();
}

bool ScopedQueryCompiler::can_receive_projection(uint32_t partitions, size_t sources) const {
    if (sources != 1 && (sources != 2 || planning_options().optimizer.disabled(NativeOptimizerRule::JoinOrder)))
        return false;
    return read_manager_ && application_ && fixed_sources_.metadata_reads_ &&
        application_->fragment_policy_allows(partitions, planning_options(), {});
}

std::unique_ptr<ScopedProjectionRead::State> ScopedQueryCompiler::begin_projection(
        const BoundRelation &source, uint32_t partitions, const std::string &principal,
        const PlanningCheck &check, bool explain) const {
    check();
    if (!source.definition.snapshot || !can_receive_projection(partitions)) return {};
    // Reauthorize before deserializing any authenticated plan, even though
    // physical file selection now depends on the restored filter.
    fixed_sources_.authorize_(principal);
    check();
    auto state = std::make_unique<ScopedProjectionRead::State>();
    state->manager = read_manager_;
    state->application = application_;
    state->options = planning_options();
    state->options.coalesce_fragment_result = options_.coalesce_fragment_result;
    state->partitions = partitions;
    state->scope = read_manager_->create();
    if (!explain) {
        state->principal = principal;
        state->observe = options_.observe;
        state->lookup = options_.lookup_stats;
    }
    return state;
}

CompiledQuery ScopedQueryCompiler::compile_master_projection(const VerifiedProjection &input,
        uint32_t partitions, const std::string &principal, const PlanningCheck &check, bool master_scan) const {
    check();
    if (input.right()) require(can_receive_projection(partitions, 2), "join no longer admissible");
    auto state = begin_projection(input.source(), partitions, principal, check, input.explain());
    require(bool(state), "projection no longer admissible");
    state->input = application_->import_projection(input);
    native_preparation_detail::trace_read_policy(state->options, options_.source_exchange_reuse);
    StartupTrace timing("master", "query.compile_projection");
    return ScopedProjectionRead(std::move(state)).compile(check,
        [&](const DuckDBProjection &projection, ScopedProjectionRead::State &read) {
            return fixed_sources_.resolve_(FixedQuerySources::ProjectionInput{input.source(), projection, input.right()},
                SourceAccess::Read, check, read.scope, {}, master_scan, nullptr, read.lookup ? &read.reads : nullptr);
        });
}

std::unique_ptr<ScopedProjectionRead> ScopedQueryCompiler::try_prepare_master_projection(
        duckdb::LogicalOperator &plan, const std::string &environment, const DuckDBProjection &projection,
        const BoundRelation &source, const LogicalSchema &output, uint32_t partitions, const std::string &principal,
        const PlanningCheck &check, bool master_scan, bool explain) const {
    // Local offers already expose the shape. Decline before opening the
    // read scope so the ordinary request is the only one to acquire files.
    if (projection.shared_join() && !allows_shared_join()) {
        check();
        return {};
    }
    auto state = begin_projection(source, partitions, principal, check, explain);
    if (!state) return {};
    // Local capture still owns a live Binder. Pin synchronously, never
    // retain the caller's plan in the pending read.
    state->fixed = fixed_sources_.resolve_(FixedQuerySources::ProjectionInput{source, projection},
        SourceAccess::Read, check, state->scope, {}, master_scan, nullptr, state->lookup ? &state->reads : nullptr);
    state->input = application_->try_capture_projection(plan, environment, projection, source, output,
        state->fixed, partitions, state->options, {});
    check();
    if (!state->input) return {};
    return std::unique_ptr<ScopedProjectionRead>(new ScopedProjectionRead(std::move(state)));
}

CompiledQuery ScopedProjectionRead::compile(const PlanningCheck &check) {
    return compile(check, {});
}

CompiledQuery ScopedProjectionRead::compile(const PlanningCheck &check,
        const std::function<TableCatalog(const DuckDBProjection &, State &)> &pin) {
    // Consume even on cancellation. Once accepted, a native failure must
    // never trigger a second submission or reopen a different snapshot.
    auto state = std::move(state_);
    if (!state) throw std::logic_error("projection read already consumed");
    check();
    const auto prepare_files = [&] {
        if (state->options.source_row_group_splitting)
            collect_managed_row_groups(state->fixed, state->options.source_partition_bytes, check);
    };
    ProjectionSources sources = std::cref(state->fixed);
    if (pin) {
        sources = ProjectionPin([&](duckdb::LogicalOperator &, const DuckDBProjection &projection) -> const TableCatalog & {
            check();
            require(state->fixed.empty(), "projection input already pinned");
            state->fixed = pin(projection, *state);
            prepare_files();
            return state->fixed;
        });
    } else {
        prepare_files();
    }
    const bool statistics = state->lookup || state->observe;
    ProjectionColumns columns;
    auto job = state->application->compile_projection_job(*state->input, sources, state->partitions,
        check, state->options, {}, statistics ? &columns : nullptr);
    check();
    if (statistics) {
        const ReadStatisticsInput input = std::move(columns);
        if (state->lookup) {
            // Observations cannot change a distribution fixed by the accepted LP.
            try { state->lookup(input, state->fixed, state->reads, check, nullptr); }
            catch (...) { check(); }
            check();
        }
        job.read_published = publication_observer(state->observe, input, state->fixed, state->principal);
        check();
    }
    // No preparation Jobs borrow this lease. The result is the sole final
    // read, just as in MetadataReadPlanningJobs::bind_final_read.
    require(!job.lifecycle, "projection Job already owns a read lifecycle");
    job.lifecycle = std::move(state->scope);
    return job;
}

CompiledQuery ScopedQueryCompiler::compile(const NativeQuery &plan, uint32_t partitions, const std::string &principal,
        const PlanningCheck &check_cancelled, std::optional<MetadataIntegerEquality> delete_equality,
        const std::vector<std::string> &rewrite_files, bool master_scan, PlanningJobExecutor *jobs,
        bool table_write, const std::vector<std::string> &import_files, bool preserve_import_file, Route route) const {
    const auto &read_manager = read_manager_;
    const auto &spark_read_application = application_;
    const auto &source_options = options_.source;
    const auto &native_optimizer = options_.native_optimizer;
    const bool source_aqe_enabled = options_.source_aqe_enabled;
    const bool source_coalesce_enabled = options_.source_coalesce_enabled;
    const bool source_exchange_reuse = options_.source_exchange_reuse;
    const bool dpp_reuse_broadcast_only = options_.dpp_reuse_broadcast_only;
    const auto scope = [&] {
        lemo::StartupTrace timing("master", "query.read_scope_create");
        return read_manager ? read_manager->create() : std::shared_ptr<lemo::MetadataReadScope>{};
    }();
    try {
        PartitionFileSelectors selectors;
        std::map<std::string, MetadataRead> reads;
        // EXPLAIN receives the same pinned manifest as execution, without
        // a job executor. Only execution may request additional NDV data.
        const bool read_query = !table_write && !plan.native_analysis_only;
        const bool use_manifest = read_query && native_optimizer.cbo_enabled;
        const bool lookup_ndv = read_query && jobs && options_.lookup_stats;
        auto fixed=[&] { lemo::StartupTrace timing("master","query.fixed_sources");
            if (!import_files.empty()) {
                require(table_write && !delete_equality && rewrite_files.empty() &&
                    plan.relational && plan.relational->relations.size() == 1 &&
                    plan.relational->relations.front().table == "__lemo_file_import" &&
                    !plan.relational->relations.front().definition.snapshot,
                    "invalid job-owned import source");
                TableDefinition input;
                input.schema = plan.relational->relations.front().definition.schema;
                if (preserve_import_file) {
                    require(import_files.size() == 1,"preserved import requires one file");
                    input.parquet_read_schema=plan.relational->relations.front().definition.parquet_read_schema;
                }
                const bool remote = import_files.front().rfind("hdfs://", 0) == 0 || import_files.front().rfind("s3://",0)==0;
                const auto scheme=remote?import_files.front().substr(0,import_files.front().find("://")):std::string{};
                for (const auto &file : import_files) {
                    require(remote ? file.rfind(scheme+"://",0)==0 : file.find("://")==std::string::npos || file.rfind("file:///",0)==0,
                        "file import cannot mix storage schemes");
                    if (remote) input.object_uris.push_back(file);
                    else input.files.emplace_back(file.rfind("file://", 0) == 0 ? file.substr(7) : file);
                }
                return TableCatalog{{"__lemo_file_import", std::move(input)}};
            }
            return fixed_sources_(plan,principal,lemo::SourceAccess::Read,check_cancelled,scope,delete_equality,master_scan,
                !table_write && source_aqe_enabled ? &selectors : nullptr,
                (use_manifest || lookup_ndv) ? &reads : nullptr); }();
        if (scope && source_options.row_group_splitting && !table_write && !plan.native_analysis_only &&
            import_files.empty() && rewrite_files.empty() && !delete_equality)
            collect_managed_row_groups(fixed, source_options.partition_bytes, check_cancelled);
        std::map<std::string, FileGroupObservation> file_groups;
        FixedCostCatalog costs;
        if (lookup_ndv) {
            check_cancelled();
            try {
                file_groups = options_.lookup_stats(std::cref(plan), fixed, reads, check_cancelled,
                    native_optimizer.cbo_enabled ? &costs : nullptr);
            } catch (...) {
                check_cancelled();
                costs.clear();
            }
        }
        if (use_manifest) attach_manifest_costs(reads, fixed, costs);
        reads.clear();
        if (lookup_ndv || use_manifest) check_cancelled();
        if (!rewrite_files.empty())
            lemo::restrict_rewrite_sources(fixed, rewrite_files);
        std::function<void()> published;
        if (!table_write && jobs)
            published = publication_observer(options_.observe, std::cref(plan), fixed, principal);
        auto native_options = planning_options();
        native_options.single_source_partition = preserve_import_file || !rewrite_files.empty();
        check_cancelled();
        auto compiled = [&]() -> lemo::CompiledQuery {
            if (!spark_read_application)
                throw lemo::ClusterQueryError("0A000", "Spark read planning application is unavailable");
            if (!table_write && (delete_equality || !rewrite_files.empty()))
                throw lemo::ClusterQueryError("0A000", "restricted write inputs require a table-write action");
            const auto checked = native_preparation_detail::check_read_request(
                plan, partitions, native_options, source_exchange_reuse);
            auto fixed_jobs = lemo::bind_metadata_read_jobs(jobs, read_manager.get(), fixed,
                [&](const std::string &name) {
                    const auto dynamic = managed_target_(name);
                    const auto named = catalog_tables_.find(name);
                    require(dynamic || named != catalog_tables_.end(),
                        "fixed read has no registered metadata table binding");
                    return lemo::resolve_metadata_table(dynamic ? *dynamic : named->second);
                },check_cancelled, table_write ? nullptr : scope);
            const auto bind_result = [&](CompiledQuery job) {
                if (fixed_jobs && !table_write) return fixed_jobs->bind_final_read(std::move(job));
                return job;
            };
            // Decide while both paths can still borrow the same authorized
            // snapshot. Never retry a failed fragment via recipe planning.
            // Master reads and EXPLAIN share projection admission. Only the
            // isolated resolver may also admit multi-stage experiments.
            const bool master_projection = route == Route::MasterRead &&
                plan.relational && plan.relational->relations.size() == 1 && plan.native_blocks.size() == 1 &&
                !plan.native_blocks.front().aggregation && !plan.native_blocks.front().materialized;
            const bool explain = route == Route::MasterRead && !jobs;
            if (read_query && scope && (fixed_jobs || explain) &&
                    (master_projection || route == Route::IsolatedRead)) {
                native_options.coalesce_fragment_result = options_.coalesce_fragment_result;
                auto fragment = spark_read_application->try_compile_scoped_fragment(
                    checked, fixed, partitions, native_options, selectors, check_cancelled);
                if (fragment) return bind_result(std::move(*fragment));
            }
            auto preparation = native_preparation_detail::prepare_standard_read(
                partitions, native_options, !table_write && source_aqe_enabled,
                !table_write && source_coalesce_enabled, source_exchange_reuse, dpp_reuse_broadcast_only);
            const bool dynamic_pruning = preparation.conf->dynamic_partition_pruning_enabled();
            std::optional<TableCatalog> fallback_sources;
            if (!table_write && spark_read_application->has_shared_planning_owner())
                fallback_sources = fixed;
            bind_independent_partition_pruning(preparation, fixed, selectors);
            std::optional<ReadKey> key;
            std::shared_ptr<const NativeResultRecipe> recipe;
            const auto conf = preparation.conf;
            // Only stable manifest summaries participate in the key.
            // A published NDV can change independently of the snapshot.
            const bool use_costs = !costs.empty() && conf->cbo_enabled();
            if (read_plans_ && !table_write && !master_scan && !delete_equality &&
                    rewrite_files.empty() && import_files.empty() && !preserve_import_file &&
                    !fallback_sources && fixed_jobs && scope && selectors.empty()) {
                key = ReadKey::capture(plan, fixed, principal, partitions, *conf, costs);
                if (key) recipe = read_plans_->find(*key);
                check_cancelled();
            }
            if (use_costs) {
                preparation.configure = [configure = std::move(preparation.configure),
                        costs = std::move(costs)](execution::PlanningOwnerAccess &access) mutable {
                    auto configuration = configure(access);
                    configuration.fixed_costs = std::move(costs);
                    return configuration;
                };
            }
            // These single-source diagnostics must not enter the reusable read key.
            if (!file_groups.empty() && fixed.size() == 1)
                fixed.begin()->second.observed_file_groups = std::move(file_groups);
            auto lowered = spark_read_application->compile_with_recipe(checked, std::move(fixed),
                std::move(preparation.conf), std::move(preparation.configure), preparation.identity,
                preparation.session, check_cancelled, scalar_storage_schema(plan.native_blocks.at(plan.native_root - 1).output_schema),
                fixed_jobs ? &*fixed_jobs : nullptr, table_write, false, recipe.get());
            if (key && !recipe && key->settings == conf->get_all_confs()) {
                auto issued = capture_result_recipe(lowered, conf);
                if (issued) read_plans_->insert(std::move(*key), std::move(issued));
                check_cancelled();
            }
            if (!lowered.query.cache_generations.empty()) {
                require(fallback_sources.has_value(), "cache read requires fixed fallback sources");
                std::vector<SourceSnapshot> snapshots;
                for (const auto &entry : *fallback_sources)
                    if (entry.second.snapshot) snapshots.push_back(*entry.second.snapshot);
                auto versions = fixed_jobs ? fixed_jobs->fixed_versions() : std::vector<MetadataReadJobVersion>{};
                lowered.query.cache_read_fallback = std::make_shared<FixedCacheReadFallback>(
                    std::move(snapshots),
                    [plan, fixed = std::move(*fallback_sources), native_options, partitions,
                     source_aqe_enabled, source_coalesce_enabled, source_exchange_reuse, dpp_reuse_broadcast_only,
                     read_manager, spark_read_application, selectors, versions = std::move(versions)]
                    (const PlanningCheck &check, PlanningJobExecutor &jobs) {
                        MetadataReadPlanningJobs retry_jobs(jobs, read_manager.get(), versions, check);
                        // A retry owns a new request check, even for the same captured snapshot.
                        const auto retry_read = native_preparation_detail::check_read_request(
                            plan, partitions, native_options, source_exchange_reuse);
                        auto retry = native_preparation_detail::prepare_standard_read(partitions, native_options,
                            source_aqe_enabled, source_coalesce_enabled, source_exchange_reuse, dpp_reuse_broadcast_only);
                        const bool dynamic_pruning = retry.conf->dynamic_partition_pruning_enabled();
                        bind_independent_partition_pruning(retry, fixed, selectors);
                        auto original = spark_read_application->compile_with_recipe(retry_read, fixed, std::move(retry.conf),
                            std::move(retry.configure), retry.identity, retry.session, check,
                            scalar_storage_schema(plan.native_blocks.at(plan.native_root - 1).output_schema),
                            &retry_jobs, false, true, nullptr);
                        bind_broadcast_scan_preparation(original, selectors, dynamic_pruning, native_options.optimizer);
                        return retry_jobs.bind_fixed_read(std::move(original.query));
                    });
            }
            if (!table_write) bind_broadcast_scan_preparation(lowered, selectors, dynamic_pruning, native_options.optimizer);
            return bind_result(std::move(lowered.query));
        }();
        compiled.read_published = std::move(published);
        if (!compiled.lifecycle) compiled.lifecycle = scope;
        return compiled;
    } catch (...) {
        if (scope) scope->finish(false);
        throw;
    }
}

CompiledQuery ScopedQueryCompiler::operator()(const NativeQuery &plan, uint32_t partitions,
    const std::string &principal, const PlanningCheck &check_cancelled,
    std::optional<MetadataIntegerEquality> delete_equality, const std::vector<std::string> &rewrite_files,
    bool master_scan, PlanningJobExecutor *jobs, bool table_write,
    const std::vector<std::string> &import_files, bool preserve_import_file) const {
    return compile(plan, partitions, principal, check_cancelled, delete_equality, rewrite_files, master_scan,
        jobs, table_write, import_files, preserve_import_file, Route::Standard);
}

CompiledQuery ScopedQueryCompiler::compile_master_read(const NativeQuery &plan, uint32_t partitions,
        const std::string &principal, const PlanningCheck &check, bool master_scan, PlanningJobExecutor *jobs) const {
    return compile(plan, partitions, principal, check, {}, {}, master_scan, jobs, false, {}, false,
        Route::MasterRead);
}

CompiledQuery ScopedQueryCompiler::compile_isolated_read(const NativeQuery &plan, uint32_t partitions,
        const std::string &principal, const PlanningCheck &check, PlanningJobExecutor &jobs, bool master_scan) const {
    return compile(plan, partitions, principal, check, {}, {}, master_scan, &jobs, false, {}, false,
        Route::IsolatedRead);
}
} // namespace lemo
