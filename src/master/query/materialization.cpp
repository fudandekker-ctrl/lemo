#include "cspark/master/materialization.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace cspark {
void MaterializationState::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, AqeTelemetry *telemetry, const ValidatedAdaptivePlan *validated) {
    AqeTelemetry::Scope validation(telemetry, AqeTelemetry::MaterializationValidate);
    validate_plan(plan);
    ExecutionPlan owned_plan;
    if (validated) {
        if (validated->query_ != query_ || !same_adaptive_plan(plan, validated->plan_))
            throw std::runtime_error("adaptive plan differs from codec-validated revision");
        // The writer's independent decoded graph has no caller-mutable aliases.
        // Its immutable expressions can be shared after the writer advances.
        owned_plan = validated->plan_;
    } else {
        // Standalone callers retain the complete wire limits and round-trip gate.
        // The hot path supplies evidence from the already committed writer.
        encode_plan(plan, query_, &owned_plan);
    }
    validation.stop();
    AqeTelemetry::Scope expected_timer(telemetry, AqeTelemetry::ExpectedBuild);
    std::set<uint32_t> unique;
    for (auto id : stages) {
        if (!unique.insert(id).second || ready_.count(id)) throw std::runtime_error("adaptive stage duplicated or materialized");
        for (const auto &entry : latest_attempts_) if (entry.first.first == id)
            throw std::runtime_error("adaptive stage has selected attempts");
        const auto updated = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        const auto previous = std::find_if(plan_.stages.begin(), plan_.stages.end(), [&](const auto &s) { return s.id == id; });
        if (updated == plan.stages.end() || previous == plan_.stages.end()) throw std::runtime_error("adaptive stage missing");
    }
    expected_timer.stop();
    AqeTelemetry::Scope contract(telemetry, AqeTelemetry::ContractEncodeCompare);
    using Comparison = adaptive_comparison_detail::Comparison;
    bool same = Comparison::same_header(plan_, plan) && plan_.stages.size() == plan.stages.size();
    for (size_t i = 0; same && i < plan_.stages.size(); ++i) {
        const auto &previous = plan_.stages[i];
        const auto &updated = plan.stages[i];
        if (!unique.count(previous.id)) {
            same = Comparison::same(previous, updated);
            continue;
        }
        // Keep the same declared-field gate without copying untouched Stages.
        // Stage order/identity and every other field still use the full comparator.
        auto expected = previous;
        expected.tasks = updated.tasks;
        expected.physical_read = updated.physical_read;
        expected.shuffle_reads = updated.shuffle_reads;
        // Native algorithm changes still require the live candidate proof.
        if (validated) expected.native_fragment = updated.native_fragment;
        same = Comparison::same(expected, updated);
    }
    if (!same) throw std::runtime_error("adaptive plan changes undeclared fields");
    contract.stop();
    AqeTelemetry::Scope install(telemetry, AqeTelemetry::MaterializationInstall);
    plan_ = std::move(owned_plan);
}
MaterializationState::MaterializationState(const ExecutionPlan &plan, std::string query, std::string digest)
    : query_(std::move(query)), digest_(std::move(digest)) {
    // Establish ownership/complete validation once at plan admission. Retain
    // the encoder's existing mandatory independent decode, not caller aliases.
    encode_plan(plan, query_, &plan_);
}
const Materialization &MaterializationState::commit(uint32_t dataset, const std::vector<ResultManifest> &selected) {
    // Validate a complete selection before touching a previously ready generation.
    Materialization value;
    value.statistics = summarize_selected(dataset, selected);
    for (const auto &manifest : selected) for (const auto &output : manifest.outputs)
        value.blocks.push_back({manifest.identity, output});
    std::sort(value.blocks.begin(), value.blocks.end(), [](const auto &a, const auto &b) {
        if (a.producer.task_id != b.producer.task_id) return a.producer.task_id < b.producer.task_id;
        if (a.output.port != b.output.port) return a.output.port < b.output.port;
        return a.output.partition < b.output.partition;
    });
    for (const auto &manifest : selected) {
        const auto &id = manifest.identity;
        const auto previous = latest_attempts_.find({dataset, id.task_id});
        if ((previous != latest_attempts_.end() && id.attempt_id < previous->second) ||
            invalidated_.count({dataset, id.task_id, id.attempt_id}))
            throw std::runtime_error("materialization cannot select stale/invalidated attempt");
    }
    const auto previous = ready_.find(dataset);
    if (previous != ready_.end()) {
        bool same = previous->second.blocks.size() == value.blocks.size();
        for (size_t i = 0; i < value.blocks.size() && i < previous->second.blocks.size(); ++i) {
            const auto &a = previous->second.blocks[i]; const auto &b = value.blocks[i];
            if (a.producer == b.producer && (a.output.partition != b.output.partition || a.output.port != b.output.port ||
                a.output.path != b.output.path || a.output.rows != b.output.rows || a.output.bytes != b.output.bytes))
                throw std::runtime_error("materialization changed immutable attempt output");
            same = same && a.producer == b.producer;
        }
        if (same) return previous->second;
    }
    for (const auto &manifest : selected)
        latest_attempts_[{dataset, manifest.identity.task_id}] = manifest.identity.attempt_id;
    auto &generation = generations_[dataset];
    if (generation == std::numeric_limits<uint64_t>::max()) throw std::runtime_error("materialization generation overflow");
    value.generation = ++generation;
    ready_[dataset] = std::move(value);
    return ready_.at(dataset);
}
bool MaterializationState::invalidate(const TaskIdentity &producer) {
    const auto found = ready_.find(producer.stage_id);
    if (found == ready_.end()) return false;
    const auto &selected = found->second.statistics.selected;
    if (std::find(selected.begin(), selected.end(), producer) == selected.end()) return false;
    invalidated_.emplace(producer.stage_id, producer.task_id, producer.attempt_id);
    ready_.erase(found);
    return true;
}
const Materialization *MaterializationState::ready(uint32_t dataset) const {
    const auto found = ready_.find(dataset);
    return found == ready_.end() ? nullptr : &found->second;
}
} // namespace cspark
