#include "cspark/native_planning/stage.hpp"
#include <algorithm>
#include <stdexcept>

namespace cspark {
std::vector<std::vector<PlanInput>> native_source_partition_groups(const NativeSourceFiles &source) {
    if(source.partitions)return source.partitions->groups;
    std::vector<std::vector<PlanInput>> groups;
    for(const auto &file:source.files){PlanInput input;input.file=file;groups.push_back({std::move(input)});}
    for(const auto &uri:source.object_uris){PlanInput input;input.uri=uri;groups.push_back({std::move(input)});}
    if(groups.empty()){PlanInput input;input.empty=true;groups.push_back({std::move(input)});}
    return groups;
}
ExecutionPlan native_hash_join_stages(const NativeTaskFragment &left,
    const std::vector<std::filesystem::path> &left_files, const NativeTaskFragment &right,
    const std::vector<std::filesystem::path> &right_files, const NativeTaskFragment &join, uint32_t buckets) {
    for (const auto *fragment : {&left, &right, &join}) validate_native_task_fragment(*fragment);
    if (!buckets || buckets > 4096 || (join.partitioning.scope != NativePartitionScope::HashJoin &&
        join.partitioning.scope != NativePartitionScope::PartialAggregate && join.partitioning.scope != NativePartitionScope::HashJoinAggregate) ||
        left.partitioning.scope != NativePartitionScope::RowLocal || right.partitioning.scope != NativePartitionScope::RowLocal)
        throw std::invalid_argument("native Hash Join requires row-local producers and a proven Join");
    ExecutionPlan plan;
    plan.partition_count = buckets; plan.partition_rule = PartitionRule::DuckDBHash; plan.result_stage = 3;
    plan.strategy_reason = join.partitioning.scope == NativePartitionScope::HashJoinAggregate ?
        "native Join hash partition reuse / complete grouped aggregate / no second Exchange" :
        "native two-sided Hash Exchange";
    const std::vector<std::filesystem::path> *files[] = {&left_files, &right_files};
    const NativeTaskFragment *fragments[] = {&left, &right};
    for (uint32_t side = 0; side < 2; ++side) {
        const auto &source = join.sources.at(side);
        const auto key = std::find_if(join.partitioning.keys.begin(), join.partitioning.keys.end(),
            [&](const auto &k) { return k.port == source.port; });
        if (key == join.partitioning.keys.end() || source.schema != fragments[side]->output_schema)
            throw std::invalid_argument("native Hash Join producer signature mismatch");
        PlanStage stage; stage.id = side + 1; stage.native_fragment = *fragments[side];
        stage.exchanges = {{side + 1, 0, ExchangeKind::Hash, buckets, key->field}};
        const auto count = std::max<size_t>(1, files[side]->size());
        for (uint32_t i = 0; i < count; ++i) {
            PlanTask task; task.id = i;
            PlanInput input;
            if (files[side]->empty()) input.empty = true; else input.file = files[side]->at(i);
            task.inputs.push_back(input);
            task.input_ports = {{fragments[side]->sources.at(0).port, {0}, PartitionReadKind::Source, 0}};
            task.output_ports = {{0, OutputLayout::Hash, buckets, 0, key->field}};
            stage.tasks.push_back(std::move(task));
        }
        plan.stages.push_back(std::move(stage));
    }
    PlanStage consumer; consumer.id = 3; consumer.native_fragment = join;
    for (uint32_t bucket = 0; bucket < buckets; ++bucket) {
        PlanTask task; task.id = bucket;
        for (uint32_t side = 0; side < 2; ++side) {
            PlanInputPort port; port.port = join.sources[side].port;
            port.kind = PartitionReadKind::Shuffle; port.exchange = side + 1;
            for (const auto &producer : plan.stages[side].tasks) {
                port.inputs.push_back(static_cast<uint32_t>(task.inputs.size()));
                PlanInput input; input.producer = ProducerPartition{side + 1, producer.id, bucket, 0};
                task.inputs.push_back(input);
            }
            task.input_ports.push_back(std::move(port));
        }
        task.output_ports = {{0, OutputLayout::Single, 1, 0, 0}};
        consumer.tasks.push_back(std::move(task));
    }
    plan.stages.push_back(std::move(consumer));
    validate_plan(plan);
    return plan;
}
} // namespace cspark
