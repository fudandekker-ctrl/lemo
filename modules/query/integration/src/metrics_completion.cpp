#include "lemo/cli/metrics_completion.hpp"
#include "lemo/common/fingerprint.hpp"
#include <duckdb/common/types/data_chunk.hpp>
#include <mutex>
#include <map>
#include <set>
#include <tuple>
#include <iostream>
namespace lemo::execution {
struct MetricsCompletion::Impl {
    using Attempt = std::tuple<std::string, uint32_t, uint32_t, uint32_t>;
    using Output = std::tuple<std::string, uint32_t, uint32_t>;
    std::map<int64_t, AggregatingAccumulator::NativePtr> originals;
    std::map<int64_t, metric::SQLMetric::Ptr> row_counts;
    std::mutex mutex;
    std::map<Attempt, std::string> completed;
    std::set<Output> result_outputs;
};
MetricsCompletion::MetricsCompletion(std::vector<AggregatingAccumulator::NativePtr> originals,
        std::vector<metric::SQLMetric::Ptr> row_counts) : impl_(std::make_shared<Impl>()) {
    for (auto &original : originals) {
        if (!original) throw std::invalid_argument("missing original metrics accumulator");
        original = original->sealed_handle();
        auto inserted = impl_->originals.emplace(original->id(), original);
        if (!inserted.second && inserted.first->second != original) throw std::logic_error("conflicting original metric identity");
    }
    for (auto &counter : row_counts) {
        if (!counter) throw std::invalid_argument("missing original SQL row-count metric");
        counter = counter->sealed_handle(); (void)counter->native_row_count_identity();
        if (impl_->originals.count(counter->id())) throw std::logic_error("conflicting native metric target kind");
        auto inserted = impl_->row_counts.emplace(counter->id(), counter);
        if (!inserted.second && inserted.first->second != counter)
            throw std::logic_error("conflicting original SQLMetric identity");
    }
}
MetricsCompletion::~MetricsCompletion() = default;
std::function<bool()> MetricsCompletion::prepare(const TaskSpec &spec, const ResultManifest &result, bool source_result_task) {
    validate_result_layout(spec, result);
    if (result.metrics.empty()) return {};
    const auto id = result.identity;
    const Impl::Attempt attempt{id.query_id, id.stage_id, id.task_id, id.attempt_id};
    const Impl::Output output{id.query_id, id.stage_id, id.task_id};
    std::string receipt;
    for (const auto &metric : result.metrics) receipt += std::to_string(metric.accumulator) + ":" + metric.definition + ":" +
        std::to_string(metric.zero) + ":" + std::to_string(metric.bytes) + ":" + metric.sha256 + ";";
    const auto digest = fingerprint_bytes(receipt).sha256;
    {
        std::lock_guard<std::mutex> lock(impl_->mutex);
        if (auto found = impl_->completed.find(attempt); found != impl_->completed.end()) {
            if (found->second != digest) throw std::logic_error("conflicting metric completion for the same Task attempt");
            return [] { return true; };
        }
        if (source_result_task && impl_->result_outputs.count(output)) return [] { return true; };
    }
    struct Updates {
        AggregatingAccumulator::NativePtr accumulator;
        metric::SQLMetric::Ptr row_count;
        std::string definition;
        std::vector<AggregatingAccumulator::Row> states;
    };
    std::map<int64_t, Updates> groups;
    for (const auto &metric : result.metrics) {
        auto &group = groups[metric.accumulator];
        if (!group.accumulator && !group.row_count) {
            const auto retained = impl_->originals.find(metric.accumulator);
            group.accumulator = retained == impl_->originals.end() ?
                std::dynamic_pointer_cast<AggregatingAccumulator>(util::AccumulatorContext::get(metric.accumulator)) : retained->second;
            if (!group.accumulator) {
                const auto retained_count = impl_->row_counts.find(metric.accumulator);
                group.row_count = retained_count == impl_->row_counts.end() ?
                    std::dynamic_pointer_cast<::lemo::execution::metric::SQLMetric>(util::AccumulatorContext::get(metric.accumulator)) : retained_count->second;
                if (group.row_count) group.row_count = group.row_count->sealed_handle();
            }
            const auto identity = group.accumulator ? group.accumulator->definition_identity() :
                group.row_count ? group.row_count->native_row_count_identity() : std::string{};
            if (identity != metric.definition || (!group.accumulator && !group.row_count))
                throw std::logic_error("metric completion has no matching original accumulator");
            group.definition = metric.definition;
        } else if (group.definition != metric.definition) throw std::logic_error("conflicting metric definitions in one Task");
        if (metric.zero) continue;
        if (metric.path.empty()) {
            auto empty = std::make_shared<duckdb::DataChunk>(); empty->InitializeEmpty({}); empty->SetCardinality(1);
            group.states.push_back(std::move(empty));
        } else group.states.push_back(group.accumulator ? group.accumulator->read_state_file(metric.path.string()) :
            group.row_count->read_native_row_count_state(metric.path.string()));
    }
    std::vector<AggregatingAccumulator::PreparedMerge> updates;
    std::vector<std::pair<metric::SQLMetric::Ptr, std::vector<int64_t>>> counts;
    for (auto &group : groups) {
        if (group.second.row_count) {
            counts.emplace_back(group.second.row_count,
                group.second.row_count->prepare_native_row_counts(group.second.definition, group.second.states));
            continue;
        }
        try { updates.push_back(group.second.accumulator->prepare_merge(group.second.definition, group.second.states)); }
        catch (const std::bad_alloc &) { throw; }
        catch (const std::exception &error) {
            // Spark DAGScheduler.updateAccumulators logs NonFatal driver merge
            // failures without changing a successful Task's business result.
            std::clog << "Failed to update accumulator " << group.first << " for " << id.query_id << ": " << error.what() << '\n';
        }
    }
    auto owner = impl_;
    return [owner, attempt, output, digest, source_result_task, updates = std::move(updates), counts = std::move(counts)] {
        std::unique_lock<std::mutex> lock(owner->mutex, std::try_to_lock);
        if (!lock.owns_lock()) return false;
        if (auto found = owner->completed.find(attempt); found != owner->completed.end()) {
            if (found->second != digest) throw std::logic_error("conflicting metric completion for the same Task attempt");
            return true;
        }
        if (source_result_task && owner->result_outputs.count(output)) return true;
        // Reserve ledger nodes before modifying any accumulator; exceptions
        // cannot leave a half-applied completion that is later appended again.
        auto completion = owner->completed.emplace(attempt, digest);
        bool inserted_output = false;
        try {
            if (source_result_task) inserted_output = owner->result_outputs.insert(output).second;
            if (!AggregatingAccumulator::try_commit(updates)) {
                owner->completed.erase(completion.first);
                if (inserted_output) owner->result_outputs.erase(output);
                return false;
            }
            // Final SQLMetric::add performs no allocation or engine work. Apply
            // only after all prepared aggregate states commit under this same
            // success fence; failed/contended preparation changes no count.
            for (const auto &counter : counts) for (auto count : counter.second) counter.first->add(count);
        } catch (...) {
            owner->completed.erase(completion.first);
            if (inserted_output) owner->result_outputs.erase(output);
            throw;
        }
        return true;
    };
}
} // namespace lemo::execution
