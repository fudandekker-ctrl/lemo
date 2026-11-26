#include "lemo/master/materialization.hpp"
#include <algorithm>
#include <limits>
#include <stdexcept>

namespace lemo {
bool EmptyShuffleBuckets::contains(uint32_t port, uint32_t bucket) const {
    const auto found = ports_.find(port);
    return found != ports_.end() && bucket < found->second.buckets &&
        (found->second.words[bucket / 64] & (uint64_t{1} << (bucket % 64)));
}
void EmptyShuffleBuckets::validate_layout(const TaskSpec &spec, const ResultManifest &manifest) const {
    if (!(spec.identity == manifest.identity) || spec.table_output || manifest.table_output)
        throw std::invalid_argument("invalid compact Shuffle output identity");
    std::map<uint32_t, size_t> counts;
    size_t known_ports = 0;
    for (const auto &port : spec.output_ports) {
        const auto found = ports_.find(port.port);
        if (found == ports_.end()) continue;
        if (!partitioned_output(port.layout) || port.buckets <= 1 || port.buckets != found->second.buckets)
            throw std::invalid_argument("compact Shuffle output differs from planned buckets");
        counts.emplace(port.port, found->second.count);
        ++known_ports;
    }
    if (known_ports != ports_.size()) throw std::invalid_argument("unknown compact Shuffle output port");
    std::set<std::pair<uint32_t,uint32_t>> seen;
    for (const auto &file : manifest.outputs) {
        const auto port = std::find_if(spec.output_ports.begin(), spec.output_ports.end(),
            [&](const auto &entry) { return entry.port == file.port; });
        if (port == spec.output_ports.end() ||
            (partitioned_output(port->layout) ? file.partition >= port->buckets : file.partition != port->partition) ||
            contains(file.port, file.partition) || !seen.emplace(file.port, file.partition).second)
            throw std::invalid_argument("unexpected or duplicate compact Shuffle output");
        ++counts[file.port];
    }
    for (const auto &port : spec.output_ports)
        if (counts[port.port] != (partitioned_output(port.layout) ? port.buckets : 1))
            throw std::invalid_argument("incomplete compact Shuffle output");
}
const EmptyShuffleBuckets *MaterializedBlocks::empty_buckets(uint32_t task) const {
    const auto found = empty_.find(task);
    return found == empty_.end() ? nullptr : found->second.get();
}
bool MaterializedBlocks::is_empty(uint32_t task, uint32_t port, uint32_t bucket) const {
    const auto *empty = empty_buckets(task);
    return empty && empty->contains(port, bucket);
}
void MaterializationState::replace_unstarted_tasks(const ExecutionPlan &plan, const std::vector<uint32_t> &stages, const ValidatedAdaptivePlan *validated) {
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

    std::set<uint32_t> unique;
    for (auto id : stages) {
        if (!unique.insert(id).second) throw std::runtime_error("adaptive stage duplicated");
        const auto updated = std::find_if(plan.stages.begin(), plan.stages.end(), [&](const auto &s) { return s.id == id; });
        const auto previous = std::find_if(plan_->plan().stages.begin(), plan_->plan().stages.end(), [&](const auto &s) { return s.id == id; });
        if (updated == plan.stages.end() || previous == plan_->plan().stages.end()) throw std::runtime_error("adaptive stage missing");
    }

    using Comparison = adaptive_comparison_detail::Comparison;
    bool same = Comparison::same_header(plan_->plan(), plan) && plan_->plan().historical_stages==plan.historical_stages &&
        plan_->plan().stages.size() == plan.stages.size();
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

    plan_ = std::move(owned_plan);
}
void MaterializationState::replace_unstarted_graph(const ValidatedAdaptivePlan &proof,
    const std::vector<uint32_t> &revised) {
    if (!proof.graph_replacement() || proof.base() != plan_ || !proof.snapshot() || proof.snapshot()->query() != query_)
        throw std::runtime_error("source graph differs from current materialization version");
    for (auto id : revised) if (ready_.count(id))
        throw std::runtime_error("source graph rewrites a materialized Stage");
    for (auto id : proof.retired_stages()) if (ready_.count(id))
        throw std::runtime_error("source graph retires a materialized Stage");
    // OutputTracker checked partial selections and prepared the new empty
    // records. Existing materializations keep their original generation/digest.
    plan_ = proof.snapshot();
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
const Materialization &MaterializationState::build(uint32_t dataset, const MaterializedBlocks &selected) {
    // Validate a complete selection before touching a previously ready generation.
    Materialization value;
    value.statistics = summarize_selected(dataset, selected);
    value.retained_bytes=sizeof(Materialization)+value.statistics.query_id.capacity()+value.statistics.plan_sha256.capacity()+
        value.statistics.selected.capacity()*(sizeof(TaskIdentity)+query_.capacity()+64)+value.statistics.port_partitions.size()*128;
    for(const auto &manifest:selected.producers) {
        value.retained_bytes+=sizeof(ResultManifest)+manifest->identity.query_id.capacity()+manifest->outputs.capacity()*sizeof(OutputFile);
        for(const auto &output:manifest->outputs)value.retained_bytes+=output.path.native().capacity()*sizeof(std::filesystem::path::value_type)+32;
    }
    value.blocks = selected;
    for (const auto &entry : selected.empty_) {
        value.retained_bytes += 128;
        for (const auto &port : entry.second->ports())
            value.retained_bytes += 128 + port.second.words.capacity() * sizeof(uint64_t);
    }
    value.retained_bytes+=value.blocks.producers.capacity()*sizeof(std::shared_ptr<const ResultManifest>);
    std::sort(value.blocks.producers.begin(), value.blocks.producers.end(), [](const auto &a, const auto &b) {
        return a->identity.task_id < b->identity.task_id;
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
} // namespace lemo
