#pragma once
#include <cstdint>
#include <string>
#include <vector>
namespace lemo {
// Frozen native definitions, never executable callbacks or managed graph edges.
// The three payloads are independently checked NativeTaskFragment encodings.
struct MetricsAggregationDefinition {
    std::string identity;
    std::string update, merge, result;
    uint32_t input_columns = 0;
};
inline bool operator==(const MetricsAggregationDefinition &a, const MetricsAggregationDefinition &b) {
    return a.identity == b.identity && a.update == b.update && a.merge == b.merge && a.result == b.result && a.input_columns == b.input_columns;
}
struct TaskMetricsBinding {
    int64_t accumulator = 0;
    MetricsAggregationDefinition definition;
};
inline bool operator==(const TaskMetricsBinding &a, const TaskMetricsBinding &b) {
    return a.accumulator == b.accumulator && a.definition == b.definition;
}
struct NativeMetricsMarker {
    TaskMetricsBinding binding;
    std::vector<uint32_t> path; // Exact child path to a frozen TRUE filter.
};
inline bool operator==(const NativeMetricsMarker &a, const NativeMetricsMarker &b) {
    return a.binding == b.binding && a.path == b.path;
}
struct NativeTaskFragment;
std::vector<TaskMetricsBinding> task_metrics_bindings(const NativeTaskFragment &);
NativeTaskFragment strip_task_metrics(const NativeTaskFragment &);
void validate_metrics_aggregation_definition(const MetricsAggregationDefinition &);
std::string metrics_aggregation_identity(const MetricsAggregationDefinition &);
} // namespace lemo
