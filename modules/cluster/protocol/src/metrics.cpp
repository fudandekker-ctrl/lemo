#include "lemo/protocol/metrics_programs.hpp"
#include "lemo/protocol/task.hpp"
#include "lemo/common/fingerprint.hpp"
namespace lemo {
std::string metrics_aggregation_identity(const MetricsAggregationDefinition &value) {
    // Length delimiters prevent ambiguity across payload boundaries.
    return fingerprint_bytes(std::to_string(value.input_columns) + ":" + std::to_string(value.update.size()) + ":" + value.update +
        std::to_string(value.merge.size()) + ":" + value.merge + std::to_string(value.result.size()) + ":" + value.result).sha256;
}
namespace {
void check_program_budget(const MetricsAggregationDefinition &value) {
    if (value.update.size() + value.merge.size() + value.result.size() > 2 * 1024 * 1024 ||
        value.update.find("\nnative_metrics ") != std::string::npos || value.merge.find("\nnative_metrics ") != std::string::npos ||
        value.result.find("\nnative_metrics ") != std::string::npos)
        throw std::invalid_argument("metric program budget or nested metric program");
}
void check_program_schemas(const NativeTaskFragment &update, const NativeTaskFragment &merge,
        const NativeTaskFragment &result, uint32_t input_columns) {
    if (!update.metrics.empty() || !merge.metrics.empty() || !result.metrics.empty() || is_native_region(update) || is_native_region(merge) || is_native_region(result) ||
        update.sources.size() != 1 || merge.sources.size() != 1 || result.sources.size() != 1 ||
        update.sources[0].schema.size() != (input_columns ? input_columns : 1) ||
        update.output_schema != merge.output_schema || merge.sources[0].schema != update.output_schema ||
        result.sources[0].schema != update.output_schema)
        throw std::invalid_argument("metric aggregation program schemas or source roles differ");
}
} // namespace

MetricsAggregationDefinition make_metrics_aggregation_definition(const TaskComputationBase &update,
        const TaskComputationBase &merge, const TaskComputationBase &result, uint32_t input_columns) {
    MetricsAggregationDefinition value{{}, update.encoded_fragment(), merge.encoded_fragment(), result.encoded_fragment(), input_columns};
    check_program_budget(value);
    check_program_schemas(update.fragment(), merge.fragment(), result.fragment(), input_columns);
    value.identity = metrics_aggregation_identity(value);
    return value;
}
MetricsAggregationPrograms decode_metrics_aggregation_programs(const MetricsAggregationDefinition &value) {
    if (value.identity.empty() || value.identity != metrics_aggregation_identity(value))
        throw std::invalid_argument("metric aggregation definition digest mismatch");
    check_program_budget(value);
    MetricsAggregationPrograms programs{decode_native_task_fragment(value.update),
        decode_native_task_fragment(value.merge), decode_native_task_fragment(value.result)};
    check_program_schemas(programs.update, programs.merge, programs.result, value.input_columns);
    return programs;
}
void validate_metrics_aggregation_definition(const MetricsAggregationDefinition &value) {
    (void)decode_metrics_aggregation_programs(value);
}
std::vector<TaskMetricsBinding> task_metrics_bindings(const NativeTaskFragment &fragment) {
    std::vector<TaskMetricsBinding> result;
    const auto collect = [&](const auto &self, const NativeTaskFragment &node, size_t depth) -> void {
        if (depth > 128) throw std::invalid_argument("native metric computation nesting limit");
        for (const auto &marker : node.metrics) result.push_back(marker.binding);
        if (result.size() > 64) throw std::invalid_argument("native Task metric binding limit");
        if (is_native_region(node)) for (const auto &child : decode_native_region(node).nodes) self(self, child.fragment, depth + 1);
        else if (is_native_tail(node)) self(self, decode_native_tail(node).input, depth + 1);
        else if (is_native_range_sample(node)) self(self, decode_native_range_sample(node).input, depth + 1);
        else if (is_native_range_map(node)) self(self, decode_native_range_map(node).input, depth + 1);
    };
    collect(collect, fragment, 0); return result;
}
NativeTaskFragment strip_task_metrics(const NativeTaskFragment &fragment) {
    auto result = fragment; result.metrics.clear();
    if (is_native_region(fragment)) {
        auto region = decode_native_region(fragment);
        for (auto &node : region.nodes) node.fragment = strip_task_metrics(node.fragment);
        result = make_native_region_base(std::move(region), fragment.sources)->fragment();
    } else if (is_native_tail(fragment)) {
        auto program = decode_native_tail(fragment); result = make_native_tail(strip_task_metrics(program.input), program.limit, program.final);
    } else if (is_native_range_sample(fragment)) {
        auto program = decode_native_range_sample(fragment); result = make_native_range_sample(strip_task_metrics(program.input), program.sample, is_native_range_general(fragment));
    } else if (is_native_range_map(fragment)) {
        auto program = decode_native_range_map(fragment); result = make_native_range_map(strip_task_metrics(program.input), program.map, is_native_range_general(fragment));
    }
    return result;
}
} // namespace lemo
