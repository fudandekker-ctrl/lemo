#include "cspark/master/materialization.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace cspark {
void MaterializationState::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, AqeTelemetry *telemetry, const ValidatedAdaptivePlan *validated) {
    AqeTelemetry::Scope validation(telemetry, AqeTelemetry::MaterializationValidate);
    std::shared_ptr<const ExecutionPlanSnapshot> owned_plan;
    if (validated) {
        if (!validated->matches(plan, query_))
            throw std::runtime_error("adaptive plan differs from validated revision");
        if (plan_ != validated->snapshot_ && plan_ != validated->base_ &&
            !same_adaptive_plan(plan_->plan(), validated->base_->plan()))
            throw std::runtime_error("adaptive base differs from installed version");
        // Share the exact certified version; never copy the execution graph.
        owned_plan = validated->snapshot_;
    } else {
        // Standalone callers retain the complete wire limits and round-trip gate.
        // The hot path supplies evidence from the already committed writer.
        ExecutionPlan decoded;
        encode_plan(plan, query_, &decoded);
        owned_plan = make_plan_snapshot(std::move(decoded), query_);
    }
    validation.stop();
    AqeTelemetry::Scope expected_timer(telemetry, AqeTelemetry::ExpectedBuild);
    std::set<uint32_t> unique;
    for (auto id : stages) {
        if (!unique.insert(id).second) throw std::runtime_error("adaptive stage duplicated");
        const auto updated = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        const auto previous = std::find_if(plan_->plan().stages.begin(), plan_->plan().stages.end(), [&](const auto &s) { return s.id == id; });
        if (updated == plan.stages.end() || previous == plan_->plan().stages.end()) throw std::runtime_error("adaptive stage missing");
    }
    expected_timer.stop();
    AqeTelemetry::Scope contract(telemetry, AqeTelemetry::ContractEncodeCompare);
    using Comparison = adaptive_comparison_detail::Comparison;
    bool same = Comparison::same_header(plan_->plan(), plan) && plan_->plan().stages.size() == plan.stages.size();
    for (size_t i = 0; same && i < plan_->plan().stages.size(); ++i) {
        const auto &previous = plan_->plan().stages[i];
        const auto &updated = plan.stages[i];
        if (!unique.count(previous.id)) {
            same = Comparison::same(previous, updated);
            continue;
        }
        // Compare exactly the fields that this revision is not allowed to
        // change. Do not copy a Stage merely to overwrite its permitted fields.
        const bool computation = validated && std::find(validated->computations_.begin(),
            validated->computations_.end(), previous.id) != validated->computations_.end();
        if (computation && (!previous.native_fragment || !updated.native_fragment ||
            previous.native_fragment->output_schema != updated.native_fragment->output_schema))
            throw std::runtime_error("physical AQE changed output Schema");
        same = previous.id == updated.id && Comparison::sequence(previous.exchanges, updated.exchanges) &&
            Comparison::optional(previous.table_output, updated.table_output) &&
            Comparison::sequence(previous.native_variants, updated.native_variants) &&
            (computation || Comparison::optional(previous.native_fragment, updated.native_fragment));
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
    ExecutionPlan decoded;
    encode_plan(plan, query_, &decoded);
    plan_ = make_plan_snapshot(std::move(decoded), query_);
}
MaterializationState::MaterializationState(std::shared_ptr<const ExecutionPlanSnapshot> plan,
    std::string query, std::string digest)
    : plan_(std::move(plan)), query_(std::move(query)), digest_(std::move(digest)) {
    if (!plan_ || plan_->query() != query_) throw std::invalid_argument("materialization snapshot query mismatch");
}
const Materialization &MaterializationState::build(uint32_t dataset, const std::vector<ResultManifest> &selected) {
    // Validate a complete selection before touching a previously ready generation.
    Materialization value;
    value.statistics = summarize_selected(dataset, selected);
    value.retained_bytes=sizeof(Materialization)+value.statistics.query_id.capacity()+value.statistics.plan_sha256.capacity()+
        value.statistics.selected.capacity()*(sizeof(TaskIdentity)+query_.capacity()+64)+value.statistics.port_partitions.size()*128;
    for (const auto &manifest : selected) for (const auto &output : manifest.outputs) {
        value.blocks.push_back({manifest.identity, output});
        const auto &block=value.blocks.back();
        value.retained_bytes+=block.producer.query_id.capacity()+block.output.path.native().capacity()*sizeof(std::filesystem::path::value_type)+64;
    }
    value.retained_bytes+=value.blocks.capacity()*sizeof(MaterializedBlock);
    std::sort(value.blocks.begin(), value.blocks.end(), [](const auto &a, const auto &b) {
        if (a.producer.task_id != b.producer.task_id) return a.producer.task_id < b.producer.task_id;
        if (a.output.port != b.output.port) return a.output.port < b.output.port;
        return a.output.partition < b.output.partition;
    });
    auto &generation = generations_[dataset];
    if (generation == std::numeric_limits<uint64_t>::max()) throw std::runtime_error("materialization generation overflow");
    value.generation = ++generation;
    ready_[dataset] = std::make_shared<const Materialization>(std::move(value));
    return *ready_.at(dataset);
}
void MaterializationState::discard(uint32_t dataset) {
    ready_.erase(dataset);
}
const Materialization *MaterializationState::ready(uint32_t dataset) const {
    const auto found = ready_.find(dataset);
    return found == ready_.end() ? nullptr : found->second.get();
}
std::shared_ptr<const Materialization> MaterializationState::snapshot(uint32_t dataset) const {
    const auto found=ready_.find(dataset);
    return found==ready_.end()?nullptr:found->second;
}
} // namespace cspark
