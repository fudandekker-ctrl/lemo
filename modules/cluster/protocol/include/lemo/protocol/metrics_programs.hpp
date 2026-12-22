#pragma once
#include "lemo/protocol/native_fragment.hpp"

namespace lemo {
class TaskComputationBase;

// Only the compiler has checked bases. Encoded definitions crossing a binding
// boundary must still authenticate and decode all three programs.
MetricsAggregationDefinition make_metrics_aggregation_definition(const TaskComputationBase &update,
    const TaskComputationBase &merge, const TaskComputationBase &result, uint32_t input_columns);

struct MetricsAggregationPrograms {
    NativeTaskFragment update, merge, result;
};
MetricsAggregationPrograms decode_metrics_aggregation_programs(const MetricsAggregationDefinition &);
} // namespace lemo
