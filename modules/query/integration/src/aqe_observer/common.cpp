#include "internal.hpp"

namespace lemo::native_aqe_detail {
void require(bool value, const char *message) {
    if (!value) throw std::invalid_argument(message);
}
void add(uint64_t &sum, uint64_t value) {
    require(value <= std::numeric_limits<uint64_t>::max() - sum, "native AQE statistics overflow");
    sum += value;
}
void authenticate_source(const ExecutionPlanSnapshot &definition, const Binding &binding, const Materialization &source,
        const std::string &original_sha) {
        const auto &stats = source.statistics;
        require(source.generation > 0 && stats.query_id == definition.query() &&
            stats.plan_sha256 == (original_sha.empty() ? definition.sha256() : original_sha) && stats.stage_id == binding.producer_stage,
            "native AQE source differs from query definition");
        const auto &stages = definition.plan().stages;
        const auto stage = std::find_if(stages.begin(), stages.end(), [&](const auto &s) { return s.id == binding.producer_stage; });
        require(stage != stages.end() && stats.selected.size() == stage->tasks.size() &&
            source.blocks.producers.size() == stats.selected.size(), "native AQE incomplete selected source");
        std::set<uint32_t> tasks;
        std::map<std::pair<uint32_t,uint32_t>, PartitionStatistics> computed;
        std::vector<TaskIdentity> selected;
        for (const auto &manifest : source.blocks.producers) {
            require(bool(manifest), "native AQE null selected manifest");
            const auto &id = manifest->identity;
            const auto task = definition.find_task(binding.producer_stage, id.task_id);
            require(id.query_id == stats.query_id && id.stage_id == stats.stage_id && task &&
                tasks.insert(id.task_id).second, "native AQE selected source identity differs");
            const auto layout = definition.task_base(id.stage_id, task->native_variant)->bind(*task, id, "/validate");
            if (const auto *empty = source.blocks.empty_buckets(id.task_id)) {
                empty->validate_layout(layout, *manifest);
                for (const auto &port : empty->ports()) for (uint32_t bucket=0; bucket<port.second.buckets; ++bucket)
                    computed.try_emplace({port.first, bucket});
            } else validate_result_layout(layout, *manifest);
            for (const auto &file : manifest->outputs) {
                auto &sum = computed[{file.port, file.partition}]; add(sum.rows, file.rows); add(sum.stored_bytes, file.bytes);
            }
            selected.push_back(id);
        }
        std::sort(selected.begin(), selected.end(), [](const auto &a, const auto &b) { return a.task_id < b.task_id; });
        require(selected == stats.selected && computed.size() == stats.port_partitions.size(), "native AQE source summary differs");
        for (const auto &entry : computed) {
            const auto found = stats.port_partitions.find(entry.first);
            require(found != stats.port_partitions.end() && found->second.rows == entry.second.rows &&
                found->second.stored_bytes == entry.second.stored_bytes, "native AQE source summary differs");
        }
        // A completed zero-map Stage has no manifests or bucket summaries.
        // Its frozen empty Task set, not a missing mapper or a zero row count,
        // proves the empty Shuffle. The exact summary comparison above still
        // rejects fabricated bucket statistics for this domain.
        if (!stage->tasks.empty()) for (uint32_t bucket=0; bucket<binding.buckets; ++bucket)
            require(computed.count({binding.output_port, bucket}) == 1, "native AQE missing Shuffle bucket");

}
// Called only after authenticate_source proves complete selected output. Spark
// completes a zero-map Shuffle with null MapStats, distinct from nonempty maps
// whose output sizes are all zero. Native runtime row/byte facts remain known.
SelectedShuffleStatistics selected_shuffle_statistics(const Binding &binding, const Materialization &source) {
    if (source.statistics.selected.empty()) return {0,0,aq::NativeMaterializationMapStats::null()};
    std::vector<uint64_t> bytes;
    c::BigInt total = 0, rows = 0;
    for (uint32_t bucket=0; bucket<binding.buckets; ++bucket) {
        const auto &part = source.statistics.port_partitions.at({binding.output_port,bucket});
        bytes.push_back(part.stored_bytes); total += part.stored_bytes; rows += part.rows;
    }
    return {std::move(total),std::move(rows),aq::NativeMaterializationMapStats::create(binding.shuffle_id,std::move(bytes))};
}
} // namespace lemo::native_aqe_detail
