#include "lemo/cli/ndv_maintenance.hpp"
#include "lemo/plan/native_block_expressions.hpp"
#include "ndv_scan_budget.hpp"
#include "lemo/catalog/metadata_client.hpp"
#include "lemo/cli/metadata_maintenance.hpp"
#include "lemo/cli/metadata_read_scope.hpp"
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

std::vector<NdvDemand> ndv_demands(const NativeQuery &query, const TableCatalog &fixed,
                                   const std::map<std::string, MetadataTable> &bindings) {
    std::vector<NdvDemand> result;
    using Key = std::tuple<std::string, std::string, std::string, uint32_t>;
    std::map<Key, size_t> positions;
    if (!query.relational || query.native_analysis_only || bindings.empty()) return result;
    const auto &relations = query.relational->relations;
    for (const auto &block : query.native_blocks) {
        const auto visit = [&](const auto &self, const Expression &expr, bool key,
                               const NativeQueryBlock &owner) -> void {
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
                expr->type != DataType{TypeKind::BigInt}) return;
            const auto &input = owner.inputs[expr->relation_id - 1];
            if (input.kind != NativeQueryInputKind::Existing || input.query || !input.source ||
                input.source > relations.size()) return;
            const auto &relation = relations[input.source - 1];
            const auto bound = bindings.find(relation.table);
            const auto source = fixed.find(relation.table);
            if (bound == bindings.end() || source == fixed.end() || !source->second.snapshot) return;
            const auto &snapshot = *source->second.snapshot;
            if (snapshot.table_id.empty() || snapshot.metadata_uri.empty() || snapshot.catalog_revision <= 0) return;
            const auto &schema = source->second.schema;
            if (std::none_of(schema.begin(), schema.end(), [&](const auto &field) {
                return field.id == expr->column_id && field.type == expr->type && field.name == expr->name;
            })) return;
            const auto [it, inserted] = positions.emplace(
                Key{bound->second.catalog, snapshot.table_id, snapshot.metadata_uri, expr->column_id}, result.size());
            if (inserted) result.push_back({bound->second, snapshot, expr->column_id, key});
            else result[it->second].key |= key;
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
            if (key) visit(visit, expr, true, block);
        };
        for (const auto &group : block.groups)
            if (group && group->kind == ExpressionKind::Column) visit(visit, group, true, block);
        for (const auto &join : block.joins) predicate(predicate, join.condition);
        predicate(predicate, block.filter);
        visit_native_block_expressions(block, [&](const auto &expr) { visit(visit, expr, false, block); });
    }
    std::stable_partition(result.begin(), result.end(), [](const auto &d) { return d.key; });
    return result;
}

struct NdvMaintenance::Impl {
    using Clock = std::chrono::steady_clock;
    struct Job {
        NdvDemand demand;
        Clock::time_point due{};
        unsigned failures = 0;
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

    Outcome attempt(const NdvDemand &demand, const CancellationContext &cancel) {
        if (!available()) return Outcome::Busy;
        cancel();
        auto scope = reads->create();
        try {
            const auto &expected = demand.snapshot;
            const auto read = scope->acquire(demand.table, 0, expected.table_id, {}, false, cancel);
            if (read.revision != expected.catalog_revision || read.metadata != expected.metadata_uri ||
                read.snapshot != expected.snapshot_id) {
                scope->finish(false);
                return Outcome::Skip;
            }
            metadata::NdvPolicy policy{true, options.rows_per_window, options.files_per_window, {demand.field}, {}};
            const auto decision = collect_managed_ndv(client, read, options.version, policy,
                [&](const TableDefinition &fixed, size_t ordinal, const CancellationContext &check) {
                    if (!budget.charge(Clock::now(), *read.selected_file_rows, read.files.size()))
                        throw WindowExhausted{};
                    return execute(fixed, ordinal, scope, check);
                }, cancel);
            scope->finish(true);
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
            lock.unlock();
            Outcome outcome;
            try {
                outcome = attempt(demand, cancel);
            } catch (...) {
                outcome = Outcome::Failed;
            }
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
                jobs.erase(selected);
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
        for (auto &demand : ndv_demands(query, fixed, bindings)) impl_->offer(std::move(demand));
    } catch (...) {
        // Optional observations must not affect the query result.
        std::lock_guard<std::mutex> guard(impl_->mutex);
        ++impl_->counters.dropped;
    }
}

NdvMaintenanceStats NdvMaintenance::stats() const {
    std::lock_guard<std::mutex> guard(impl_->mutex);
    auto result = impl_->counters;
    result.pending = impl_->jobs.size();
    return result;
}
} // namespace lemo
