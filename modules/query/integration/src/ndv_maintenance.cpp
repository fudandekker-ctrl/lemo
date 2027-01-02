#include "lemo/cli/ndv_maintenance.hpp"
#include "lemo/plan/native_block_expressions.hpp"
#include "ndv_scan_budget.hpp"
#include "lemo/common/log_record.hpp"
#include "lemo/common/query_trace.h"
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/cli/metadata_maintenance.hpp"
#include "lemo/cli/fixed_sources.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/master/query_service.hpp"
#include "lemo/executor/executor.hpp"
#include <duckdb/main/database.hpp>
#include <duckdb/common/types/hyperloglog.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <algorithm>
#include <condition_variable>
#include <list>
#include <mutex>
#include <thread>
#include <tuple>

namespace lemo {
namespace {
bool same_column(const NdvDemand &a, const NdvDemand &b) {
    return a.field == b.field && a.snapshot.table_id == b.snapshot.table_id &&
        a.snapshot.metadata_uri == b.snapshot.metadata_uri && a.table.catalog == b.table.catalog;
}
} // namespace

// A complete table sample describes the grouping input only for a direct scan.
// ndv_demands has already validated the key against the fixed schema and snapshot.
static std::optional<uint32_t> observed_group_key(const NativeQuery &query, const TableCatalog &fixed,
                                                  const std::vector<NdvDemand> &demands) {
    if (query.native_root != 1 || query.native_blocks.size() != 1 || !query.relational ||
        query.relational->relations.size() != 1 || demands.empty() || !demands.front().key) return {};
    const auto &block = query.native_blocks.front();
    if (block.kind != NativeQueryKind::Select || !block.aggregation || block.groups.size() != 1 ||
        block.inputs.size() != 1 || block.joins.size() != 1 || block.joins.front().condition ||
        block.filter || block.having || !block.grouping_sets.empty() || block.distinct ||
        !block.distinct_on.empty() || !block.windows.empty() || !block.subqueries.empty() ||
        block.project_set_size() || block.has_slice || block.limit || block.offset ||
        block.limit_expression || block.offset_expression || block.is_cte_definition()) return {};
    const auto &input = block.inputs.front();
    if (input.sample || input.lateral || input.series_size()) return {};
    const auto source = fixed.find(query.relational->relations.front().table);
    if (source == fixed.end() || source->second.statistics) return {};
    return demands.front().field;
}

std::vector<NdvDemand> ndv_demands(const ReadStatisticsInput &request, const TableCatalog &fixed,
                                   const std::map<std::string, MetadataTable> &bindings) {
    std::vector<NdvDemand> result;
    using Key = std::tuple<std::string, std::string, std::string, uint32_t>;
    std::map<Key, size_t> positions;
    if (bindings.empty()) return result;
    const auto record = [&](const MetadataTable &table, const SourceSnapshot &snapshot, uint32_t field,
            bool key, bool join_key) {
        if (snapshot.table_id.empty() || snapshot.metadata_uri.empty() || snapshot.catalog_revision <= 0) return;
        const auto [it, inserted] = positions.emplace(
            Key{table.catalog, snapshot.table_id, snapshot.metadata_uri, field}, result.size());
        if (inserted) result.push_back({table, snapshot, field, key, false, join_key});
        else {
            result[it->second].key |= key;
            result[it->second].join_key |= join_key;
        }
    };
    if (const auto *projection = std::get_if<ProjectionColumns>(&request)) {
        if (projection->join) {
            const auto side = [&](const std::string &name, size_t key, const std::vector<size_t> &columns,
                                  std::optional<size_t> group) {
                const auto bound = bindings.find(name);
                const auto it = fixed.find(name);
                if (bound == bindings.end() || it == fixed.end() || !it->second.snapshot) return false;
                const auto &table = it->second;
                if (key >= table.schema.size() || table.schema[key].type != LogicalType{LogicalTypeId::BigInt})
                    return false;
                // Join multiplicity changes the group population. Track the
                // source key for NDV, never request whole-input group samples.
                if (group && (columns.empty() || columns.front() != *group || *group >= table.schema.size() ||
                    table.schema[*group].type != LogicalType{LogicalTypeId::BigInt})) return false;
                record(bound->second, *table.snapshot, table.schema[key].id, true, true);
                for (auto ordinal : columns) {
                    if (ordinal >= table.schema.size()) return false;
                    const auto &field = table.schema[ordinal];
                    if (field.type == LogicalType{LogicalTypeId::BigInt})
                        record(bound->second, *table.snapshot, field.id, group == ordinal, false);
                }
                return true;
            };
            const auto &join = *projection->join;
            if ((projection->group_ordinal && join.right_group_ordinal) ||
                !side(projection->table, join.left_key, projection->ordinals, projection->group_ordinal) ||
                !side(join.table, join.right_key, join.ordinals, join.right_group_ordinal)) return {};
            std::stable_partition(result.begin(), result.end(), [](const auto &d) { return d.key; });
            return result;
        }
        const auto bound = bindings.find(projection->table);
        const auto source = fixed.find(projection->table);
        if (bound == bindings.end() || source == fixed.end() || !source->second.snapshot) return result;
        // The receiver already checked the exact source schema and snapshot
        // before restoring the LP. Ordinals always refer to that schema.
        const auto group = projection->group_ordinal;
        if (group && (projection->ordinals.empty() || projection->ordinals.front() != *group)) return {};
        for (const auto position : projection->ordinals) {
            if (position >= source->second.schema.size()) return {};
            const auto &field = source->second.schema[position];
            if (field.type == LogicalType{LogicalTypeId::BigInt})
                record(bound->second, *source->second.snapshot, field.id, group == position, false);
            else if (group && (!projection->filtered || position == *group)) return {};
        }
        if (group && !projection->filtered && !result.empty() && !source->second.statistics)
            result.front().collect_files = true;
        return result;
    }
    const auto &query = std::get<std::reference_wrapper<const NativeQuery>>(request).get();
    if (!query.relational || query.native_analysis_only) return result;
    const auto &relations = query.relational->relations;
    for (const auto &block : query.native_blocks) {
        const auto visit = [&](const auto &self, const Expression &expr, bool key,
                               const NativeQueryBlock &owner, bool join_key = false) -> void {
            if (!expr) return;
            if (expr->kind == ExpressionKind::Scalar && expr->name == "__lemo_native_outer_ref") {
                if (expr->children.size() != 1 || expr->integer <= 0 || expr->integer > 64) return;
                auto ancestor = &owner;
                for (int64_t depth = 0; depth < expr->integer; ++depth) {
                    if (!ancestor->parent || ancestor->parent > query.native_blocks.size()) return;
                    ancestor = &query.native_blocks[ancestor->parent - 1];
                }
                self(self, expr->children.front(), false, *ancestor);
                return;
            }
            if (expr->kind != ExpressionKind::Column) {
                for (const auto &child : expr->children) self(self, child, key, owner);
                return;
            }
            if (!expr->relation_id || expr->relation_id > owner.inputs.size() ||
                expr->type != LogicalType{LogicalTypeId::BigInt}) return;
            const auto &input = owner.inputs[expr->relation_id - 1];
            if (input.kind != NativeQueryInputKind::Existing || input.query || !input.source ||
                input.source > relations.size()) return;
            const auto &relation = relations[input.source - 1];
            const auto bound = bindings.find(relation.table);
            const auto source = fixed.find(relation.table);
            if (bound == bindings.end() || source == fixed.end() || !source->second.snapshot) return;
            const auto &snapshot = *source->second.snapshot;
            const auto &schema = source->second.schema;
            if (std::none_of(schema.begin(), schema.end(), [&](const auto &field) {
                return field.id == expr->column_id && field.type == expr->type && field.name == expr->name;
            })) return;
            record(bound->second, snapshot, expr->column_id, key, join_key);
        };
        // Residual predicates and expressions over keys are ordinary references.
        const auto predicate = [&](const auto &self, const Expression &expr) -> void {
            if (!expr) return;
            if (expr->kind == ExpressionKind::And) {
                for (const auto &child : expr->children) self(self, child);
                return;
            }
            const auto &args = expr->children;
            const bool key = expr->kind == ExpressionKind::Compare && expr->name == "=" && args.size() == 2 &&
                args[0]->kind == ExpressionKind::Column && args[1]->kind == ExpressionKind::Column &&
                args[0]->relation_id != args[1]->relation_id;
            if (key) {
                const bool bigint_pair = args[0]->type == LogicalType{LogicalTypeId::BigInt} &&
                    args[1]->type == LogicalType{LogicalTypeId::BigInt};
                for (const auto &arg : args) visit(visit, arg, true, block, bigint_pair);
            }
        };
        for (const auto &group : block.groups)
            if (group && group->kind == ExpressionKind::Column) visit(visit, group, true, block);
        for (const auto &join : block.joins) predicate(predicate, join.condition);
        predicate(predicate, block.filter);
        visit_native_block_expressions(block, [&](const auto &expr) { visit(visit, expr, false, block); });
    }
    std::stable_partition(result.begin(), result.end(), [](const auto &d) { return d.key; });
    if (observed_group_key(query, fixed, result)) result.front().collect_files = true;
    return result;
}

struct NdvMaintenance::Impl {
    using Clock = std::chrono::steady_clock;
    struct Job {
        NdvDemand demand;
        Clock::time_point due{};
        unsigned failures = 0;
        Clock::time_point queued = Clock::now();
        bool file_phase = false;
    };
    struct WindowExhausted {};
    enum class Outcome { Published, Skip, Busy, Defer, Failed };
    const NdvMaintenanceOptions options;
    MetadataClient client;
    std::shared_ptr<MetadataReadManager> reads;
    Available available;
    Execute execute;
    std::mutex mutex;
    std::condition_variable wake;
    std::list<Job> jobs;
    NdvMaintenanceStats counters;
    bool stopping = false;
    CancellationSource stop;
    ndv_detail::ScanBudget budget{options.rows_per_window, options.files_per_window, options.window};
    std::thread worker;

    Impl(NdvMaintenanceOptions config, const Endpoint &endpoint, std::shared_ptr<MetadataReadManager> manager,
         Available capacity, Execute run)
        : options(std::move(config)), client(endpoint), reads(std::move(manager)),
          available(std::move(capacity)), execute(std::move(run)) {
        if (options.version.empty() || options.version.size() > 128 || options.version.find('\0') != std::string::npos ||
            !options.capacity || !options.rows_per_window || !options.files_per_window ||
            options.window.count() <= 0 || options.retry_delay.count() <= 0 ||
            options.window > std::chrono::hours(24) || options.retry_delay > std::chrono::hours(24) ||
            !reads || !available || !execute)
            throw std::invalid_argument("invalid NDV maintenance configuration");
        worker = std::thread([this] { run_loop(); });
    }
    ~Impl() {
        {
            std::lock_guard<std::mutex> guard(mutex);
            stopping = true;
        }
        stop.cancel();
        wake.notify_one();
        worker.join();
    }

    void offer(NdvDemand demand) {
        std::lock_guard<std::mutex> guard(mutex);
        // The active job remains in the list until completion. A duplicate
        // promotes queued work but never resets its retry deadline.
        for (auto &job : jobs) {
            if (same_column(job.demand, demand)) {
                job.demand.key |= demand.key;
                job.demand.collect_files |= demand.collect_files;
                ++counters.merged;
                return;
            }
        }
        if (jobs.size() >= options.capacity) {
            ++counters.dropped;
            return;
        }
        jobs.push_back({std::move(demand)});
        wake.notify_one();
    }

    struct Attempt {
        const char *reason = "failure";
        uint64_t rows = 0, files = 0;
    };

    static const char *reason_name(metadata::NdvReason reason) {
        using Reason = metadata::NdvReason;
        switch (reason) {
        case Reason::Disabled: return "disabled";
        case Reason::Cancelled: return "cancelled";
        case Reason::InvalidInput: return "invalid_input";
        case Reason::Empty: return "empty";
        case Reason::RowBudget: return "row_budget";
        case Reason::FileBudget: return "file_budget";
        case Reason::NoEligibleField: return "no_eligible_field";
        case Reason::Cached: return "cached";
        case Reason::UnusableCache: return "unusable_cache";
        case Reason::Collect: return "published";
        }
        return "unknown";
    }

    Outcome collect_file(const NdvDemand &demand, const MetadataRead &read,
                         const std::shared_ptr<ExecutionLifecycle> &scope,
                         const CancellationContext &cancel, Attempt &info) {
        if (read.files.empty() || read.files.size() > 64 || !read.selected_file_rows) {
            info.reason = "file_scope_unavailable";
            return Outcome::Skip;
        }
        MetadataClient::FileNdvBatch batch{demand.field};
        if (!client.lookup_ndv(read, options.version, {demand.field}, 300000, cancel, &batch)) {
            info.reason = "stale";
            return Outcome::Skip;
        }
        const auto field = std::find_if(read.schema.begin(), read.schema.end(),
            [&](const auto &column) { return column.id == demand.field; });
        if (field == read.schema.end() || field->type != LogicalType{LogicalTypeId::BigInt})
            throw std::runtime_error("invalid file NDV field");
        info.reason = "files_cached";
        for (size_t index = 0; index < batch.files.size(); ++index) {
            const auto &file = batch.files[index];
            if (file.unusable) {
                info.reason = "file_unusable_cache";
                continue;
            }
            if ((file.sample && !file.refill_hll_p10) || !file.rows) continue;
            if (file.rows > options.rows_per_window) {
                info.reason = "file_row_budget";
                continue;
            }
            cancel();
            if (!budget.charge(Clock::now(), file.rows, 1)) throw WindowExhausted{};
            info.rows = file.rows;
            info.files = 1;
            // Restrict only the execution source. Publication still needs the full pin.
            auto input = read;
            input.files = {read.files[index]};
            if (!read.file_bytes.empty()) input.file_bytes = {read.file_bytes.at(index)};
            input.selected_file_rows = file.rows;
            info.reason = "file_failure";
            const auto sample = execute(fixed_metadata_source(input), size_t(field - read.schema.begin()), scope, cancel);
            cancel();
            if (sample.hll_p10.size() != 1024 || sample.rows != file.rows || sample.non_null > sample.rows || sample.estimate > sample.non_null ||
                (sample.non_null == 0) != (sample.estimate == 0))
                throw std::runtime_error("incomplete file NDV scan");
            client.publish_file_ndv(read, options.version, demand.field, uint32_t(index), sample, cancel);
            info.reason = "file_published";
            return Outcome::Published;
        }
        return Outcome::Skip;
    }

    Outcome attempt(const NdvDemand &demand, bool file_phase, const CancellationContext &cancel, Attempt &info) {
        if (!available()) return Outcome::Busy;
        cancel();
        auto scope = reads->create();
        try {
            const auto &expected = demand.snapshot;
            const auto read = scope->acquire(demand.table, 0, expected.table_id, {}, false, cancel);
            if (read.revision != expected.catalog_revision || read.metadata != expected.metadata_uri ||
                read.snapshot != expected.snapshot_id) {
                scope->finish(false);
                info.reason = "stale";
                return Outcome::Skip;
            }
            if (file_phase) {
                const auto outcome = collect_file(demand, read, scope, cancel, info);
                scope->finish(true);
                return outcome;
            }
            metadata::NdvPolicy policy{true, options.rows_per_window, options.files_per_window, {demand.field}, {}};
            const auto decision = collect_managed_ndv(client, read, options.version, policy,
                [&](const TableDefinition &fixed, size_t ordinal, const CancellationContext &check) {
                    if (!budget.charge(Clock::now(), *read.selected_file_rows, read.files.size()))
                        throw WindowExhausted{};
                    info.rows = *read.selected_file_rows;
                    info.files = read.files.size();
                    return execute(fixed, ordinal, scope, check);
                }, cancel);
            scope->finish(true);
            info.reason = reason_name(decision.reason);
            return decision.reason == metadata::NdvReason::Collect ? Outcome::Published : Outcome::Skip;
        } catch (const WindowExhausted &) {
            scope->finish(false);
            return Outcome::Defer;
        } catch (...) {
            scope->finish(false);
            throw;
        }
    }

    void run_loop() {
        const auto cancel = CancellationContext{}.with(stop.token());
        std::unique_lock<std::mutex> lock(mutex);
        Clock::time_point capacity_check{};
        while (!stopping) {
            const auto now = Clock::now();
            if (now < capacity_check) {
                wake.wait_until(lock, capacity_check);
                continue;
            }
            auto due = Clock::time_point::max();
            auto selected = jobs.end();
            for (auto it = jobs.begin(); it != jobs.end(); ++it) {
                if (it->due > now) due = std::min(due, it->due);
                else if (selected == jobs.end() || (!selected->demand.key && it->demand.key)) selected = it;
            }
            if (selected == jobs.end()) {
                if (jobs.empty()) wake.wait(lock);
                else wake.wait_until(lock, due);
                continue;
            }
            const auto demand = selected->demand;
            const bool file_phase = selected->file_phase;
            const auto queued = selected->queued;
            const auto failures = selected->failures;
            const auto pending = jobs.size();
            const auto dropped = counters.dropped;
            const auto merged = counters.merged;
            lock.unlock();
            Outcome outcome;
            Attempt info;
            try {
                outcome = attempt(demand, file_phase, cancel, info);
            } catch (...) {
                if (stop.cancelled()) info.reason = "cancelled";
                outcome = Outcome::Failed;
            }
            if (outcome == Outcome::Busy) info.reason = "no_maintenance_slot";
            if (outcome == Outcome::Defer) info.reason = "window_exhausted";
            capture_log([&] {
                const auto ms = [](Clock::duration duration) {
                    return std::to_string(std::chrono::duration_cast<std::chrono::milliseconds>(duration).count());
                };
                log_stderr("master", "ndv_maintenance", outcome == Outcome::Failed ? "WARN" : "INFO",
                    "ndv_decision", info.reason, {{"table_id", demand.snapshot.table_id},
                    {"scope", file_phase ? "file" : "table"}, {"field_id", std::to_string(demand.field)}, {"age_ms", ms(now - queued)},
                    {"attempt_ms", ms(Clock::now() - now)}, {"charged_rows", std::to_string(info.rows)},
                    {"charged_files", std::to_string(info.files)}, {"prior_failures", std::to_string(failures)},
                    {"pending", std::to_string(pending)}, {"dropped", std::to_string(dropped)},
                    {"merged", std::to_string(merged)}});
            });
            lock.lock();
            if (outcome == Outcome::Busy) {
                ++counters.busy;
                capacity_check = Clock::now() + options.retry_delay;
            } else if (outcome == Outcome::Defer) {
                ++counters.deferred;
                selected->due = budget.reset();
            } else if (outcome == Outcome::Failed) {
                ++counters.failures;
                if (++selected->failures == 3) jobs.erase(selected);
                else selected->due = Clock::now() + options.retry_delay * selected->failures;
            } else {
                if (outcome == Outcome::Published) ++counters.published;
                else ++counters.skipped;
                // One scan per lifecycle. Reacquire and revalidate before the next file.
                if (selected->demand.collect_files && (!file_phase || outcome == Outcome::Published)) {
                    selected->file_phase = true;
                    selected->failures = 0;
                    jobs.splice(jobs.end(), jobs, selected);
                } else jobs.erase(selected);
            }
        }
    }
};

NdvMaintenance::NdvMaintenance(NdvMaintenanceOptions config, const Endpoint &endpoint,
    std::shared_ptr<MetadataReadManager> reads, Available available, Execute execute)
    : impl_(std::make_unique<Impl>(std::move(config), endpoint, std::move(reads),
                                   std::move(available), std::move(execute))) {}
NdvMaintenance::~NdvMaintenance() = default;

void NdvMaintenance::observe(const NativeQuery &query, const TableCatalog &fixed,
                             const std::map<std::string, MetadataTable> &bindings) noexcept {
    try {
        offer(ndv_demands(std::cref(query), fixed, bindings));
    } catch (...) {
        // Optional observations must not affect the query result.
        std::lock_guard<std::mutex> guard(impl_->mutex);
        ++impl_->counters.dropped;
    }
}

void NdvMaintenance::offer(std::vector<NdvDemand> demands) noexcept {
    try {
        for (auto &demand : demands) impl_->offer(std::move(demand));
    } catch (...) {
        std::lock_guard<std::mutex> guard(impl_->mutex);
        ++impl_->counters.dropped;
    }
}

std::string ndv_engine_version() { return duckdb::DuckDB::LibraryVersion(); }

std::map<std::string, FileGroupObservation> lookup_planning_ndv(
                 const Endpoint &endpoint, const ReadStatisticsInput &request, const TableCatalog &fixed,
                 const std::map<std::string, MetadataRead> &reads, const std::set<std::string> &internal,
                 const CancellationContext &cancel, bool observe, FixedCostCatalog *costs) {
    const auto *query = std::get_if<std::reference_wrapper<const NativeQuery>>(&request);
    if (!query && !observe) return {}; // Projections never supply join cost keys.
    using Clock = std::chrono::steady_clock;
    using namespace std::chrono;
    const auto start = Clock::now();
    const auto deadline = start + milliseconds(100);
    std::map<std::string, MetadataTable> bindings;
    using Key = std::tuple<std::string, std::string, std::string>;
    struct Batch {
        const MetadataRead *read = nullptr;
        std::vector<uint32_t> fields;
        std::vector<uint32_t> join_keys;
        std::vector<std::string> names;
        bool ambiguous = false;
        bool all_absent = true;
    };
    std::map<Key, Batch> batches;
    for (const auto &[name, read] : reads) {
        if (!internal.count(name) && name.rfind("managed:", 0) != 0) continue;
        bindings.emplace(name, read.table);
        auto &batch = batches[{read.table.catalog, read.table_id, read.metadata}];
        if (batch.read && batch.read->files != read.files) batch.ambiguous = true;
        batch.all_absent = batch.all_absent && read.whole_table_ndv_absent;
        batch.read = &read;
        batch.names.push_back(name);
    }
    const auto demands = ndv_demands(request, fixed, bindings);
    if (demands.empty()) return {};
    std::map<std::string, FileGroupObservation> observations;
    // Demand selection has already proved that the whole input is eligible.
    const auto group_key = observe && demands.front().collect_files ?
        std::optional<uint32_t>{demands.front().field} : std::nullopt;
    size_t selected = 0;
    // Observation can add fields to a batch but must not displace a cost key.
    const auto select = [&](bool for_cost) {
        for (const auto &demand : demands) {
            if (selected == 64) break;
            if (bool(costs && demand.join_key) != for_cost) continue;
            auto &batch = batches.at({demand.table.catalog, demand.snapshot.table_id, demand.snapshot.metadata_uri});
            batch.fields.push_back(demand.field);
            if (for_cost) batch.join_keys.push_back(demand.field);
            ++selected;
        }
    };
    if (costs) select(true);
    if (observe) select(false);
    if (!selected) return {};

    const auto context = CompilationDiagnosticScope::capture_context();
    const auto version = ndv_engine_version();
    MetadataClient client(endpoint);
    uint64_t hits = 0, requests = 0;
    for (const auto &[key, batch] : batches) {
        if (batch.fields.empty()) continue;
        cancel();
        // Observation also needs file samples and publications since acquisition.
        if (!observe && batch.all_absent) continue;
        const auto &read = *batch.read;
        std::optional<MetadataClient::NdvBatch> values;
        MetadataClient::FileNdvBatch files{group_key.value_or(0)};
        const bool per_file = group_key && !read.files.empty() && read.files.size() <= 64;
        const auto remaining = duration_cast<milliseconds>(deadline - Clock::now()).count();
        const char *reason = "missing";
        std::optional<bool> failed_at_budget;
        if (batch.ambiguous || !read.selected_file_rows) reason = "unknown_input";
        else if (remaining <= 0) reason = "budget";
        else {
            ++requests;
            try {
                values = client.lookup_ndv(read, version, batch.fields, static_cast<int>(remaining), cancel,
                                           per_file ? &files : nullptr);
                if (!values) reason = "invalid_input";
            } catch (...) {
                cancel();
                // The transport can report deadline and connection failures
                // through the same exception. Report only observable facts.
                reason = "lookup_failed";
                failed_at_budget = Clock::now() >= deadline;
            }
        }
        if (costs && values && !values->empty() && !batch.join_keys.empty()) {
            FixedColumnCosts input{{read.table_id, read.revision, read.metadata, read.snapshot},
                                   *read.selected_file_rows, {}, {}};
            for (auto field : batch.join_keys) {
                const auto hit = values->find(field);
                if (hit == values->end() || !hit->second.estimate) continue;
                const auto &sample = hit->second;
                NdvIdentity id{read.table_id, read.metadata, "whole-table", field, {LogicalTypeId::BigInt},
                               "approx_count_distinct", version};
                input.columns.emplace(field, FixedColumnCosts::Counts{
                    {std::move(id), sample.estimate}, sample.rows - sample.non_null});
            }
            if (!input.columns.empty()) {
                input.files = read.files;
                for (const auto &name : batch.names) {
                    if (!fixed.at(name).statistics) costs->emplace(name, input);
                }
            }
        }
        if (!observe) continue;
        if (values && !files.files.empty() && lemo_query_trace_enabled()) {
            // Key by the full location, never by task order or basename.
            for (size_t index = 0; index < files.files.size(); ++index) {
                const auto &sample = files.files[index].sample;
                if (!sample) continue;
                const auto &path = read.files[index];
                NdvIdentity identity{read.table_id, read.metadata, path, files.field, {LogicalTypeId::BigInt},
                                     "approx_count_distinct", version};
                observations.emplace(path, FileGroupObservation{{std::move(identity), sample->estimate},
                                                                sample->rows, sample->rows - sample->non_null, sample->hll_p10});
            }
        }
        for (size_t index = 0; index < files.files.size(); ++index) {
            const auto &file = files.files[index];
            capture_log([&] {
                LogRecord record("master", "planning", "INFO", "ndv_file_observation");
                record.context(context).field("table_id", read.table_id).field("revision", uint64_t(read.revision))
                    .field("field_id", uint64_t(files.field)).field("file_index", uint64_t(index))
                    .field("version", version).field("rows", file.rows)
                    .field("reason", file.sample ? "hit" : file.unusable ? "unusable_cache" : "missing");
                if (file.sample) record.field("non_null", file.sample->non_null)
                    .field("approx_ndv", file.sample->estimate)
                    .field("estimated_groups", file.sample->estimate + uint64_t(file.sample->non_null < file.rows));
                emit_log(std::cerr, std::move(record));
            });
        }
        for (auto field : batch.fields) {
            const auto *sample = values && values->count(field) ? &values->at(field) : nullptr;
            if (sample) ++hits;
            capture_log([&] {
                LogRecord record("master", "planning", "INFO", "ndv_observation");
                record.context(context).field("table_id", read.table_id).field("revision", uint64_t(read.revision))
                    .field("field_id", uint64_t(field)).field("version", version)
                    .field("reason", sample ? "hit" : reason);
                if (failed_at_budget) record.field("budget_exhausted", uint64_t(*failed_at_budget));
                if (group_key == field) {
                    record.field("group_baseline", "missing_column_stats");
                    if (sample) {
                        // Validated lookup guarantees estimate <= non_null <= rows.
                        const uint64_t null_group = sample->non_null < sample->rows;
                        record.field("null_group", null_group)
                            .field("estimated_groups", std::min(sample->rows, sample->estimate + null_group));
                    }
                }
                if (sample) record.field("rows", sample->rows).field("non_null", sample->non_null)
                    .field("approx_ndv", sample->estimate);
                emit_log(std::cerr, std::move(record));
            });
        }
    }
    if (!observe) return observations;
    const auto elapsed = duration_cast<nanoseconds>(Clock::now() - start).count();
    capture_log([&] {
        LogRecord record("master", "planning", "INFO", "ndv_lookup");
        record.context(context).field("eligible", uint64_t(demands.size())).field("selected", uint64_t(selected))
            .field("requests", requests).field("hits", hits).field("lookup_ns", uint64_t(elapsed));
        emit_log(std::cerr, std::move(record));
    });
    return observations;
}

NdvMaintenance::Execute master_ndv_executor(ClusterQueryService &service,
        std::shared_ptr<NativeReadPlanningApplication> application) {
    return [&service, application = std::move(application)](const TableDefinition &fixed, size_t ordinal,
            const std::shared_ptr<ExecutionLifecycle> &scope, const CancellationContext &cancel) {
        auto sample = std::make_shared<metadata::NdvSample>();
        service.run_maintenance_read({scope,
            [application, fixed, ordinal](const PlanningCheck &check) {
                return application->compile_ndv(fixed, ordinal, check);
            },
            [sample](const std::filesystem::path &path) {
                DuckDBExecutor reader((path.parent_path() / "ndv-reader").string());
                const auto result = reader.query("SELECT h::STRUCT(precision UTINYINT, registers UTINYINT[]), "
                    "nn, n FROM read_parquet(" +
                    sql_string(path.string()) + ") AS t(h, nn, n)",
                    [&](duckdb_data_chunk raw) {
                        auto &chunk = *reinterpret_cast<duckdb::DataChunk *>(raw);
                        if (chunk.ColumnCount() != 3 || chunk.size() != 1)
                            throw std::runtime_error("unexpected NDV result shape");
                        *sample = {chunk.GetValue(2, 0).GetValue<uint64_t>(), chunk.GetValue(1, 0).GetValue<uint64_t>(),
                                   0, {}};
                        const auto state = chunk.GetValue(0, 0);
                        if (state.IsNull()) throw std::runtime_error("missing NDV sketch");
                        const auto &fields = duckdb::StructValue::GetChildren(state);
                        if (fields.at(0).IsNull() || fields.at(0).GetValue<uint8_t>() != 10 || fields.at(1).IsNull())
                            throw std::runtime_error("invalid NDV sketch");
                        const auto &registers = duckdb::ListValue::GetChildren(fields.at(1));
                        duckdb::HyperLogLogP<10> sketch;
                        if (registers.size() != sketch.M) throw std::runtime_error("invalid NDV precision");
                        for (size_t i = 0; i < registers.size(); ++i) {
                            if (registers[i].IsNull()) throw std::runtime_error("missing NDV register");
                            const auto rank = registers[i].GetValue<uint8_t>();
                            if (rank > 55) throw std::runtime_error("invalid NDV register");
                            sketch.SetRegister(i, rank);
                            sample->hll_p10.push_back(static_cast<char>(rank));
                        }
                        sample->estimate = sketch.Count();
                        return true;
                    });
                if (result.rows != 1) throw std::runtime_error("expected one NDV result");
            }}, cancel);
        // Only bound freshly computed DuckDB estimates. A high-cardinality
        // file can also be the entire table. Never repair incoming evidence.
        if (sample->non_null > 0)
            sample->estimate = std::min(sample->estimate, sample->non_null);
        return *sample;
    };
}

NdvMaintenanceStats NdvMaintenance::stats() const {
    std::lock_guard<std::mutex> guard(impl_->mutex);
    auto result = impl_->counters;
    result.pending = impl_->jobs.size();
    return result;
}
} // namespace lemo
