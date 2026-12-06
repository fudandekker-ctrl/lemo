#pragma once
#include "lemo/execution/collect_metrics_exec.hpp"
#include "lemo/execution/limit.hpp"
#include "lemo/spark_task/native_rdd_services.hpp"
#include "lemo/protocol/metrics.hpp"
#include "lemo/execution/metric/sql_metrics.hpp"
namespace lemo {
// Native batch observation cannot reproduce a row iterator's early take.
// Refuse that unqualified combination before creating an executable artifact.
void require_native_metrics_full_input(execution::SparkPlan::Ptr);
execution::PlanningBorrow<const execution::CollectMetricsExec> native_local_limit_metrics(
    const execution::BaseLimitExec &);
MetricsAggregationDefinition compile_metrics_aggregation(duckdb::Connection &,
    const execution::CollectMetricsExec::Metrics &, const execution::SparkPlan::Attributes &);
// Both factories retain only checked native definitions and authentic services.
execution::MetricsAggregateKernelAttachment make_metrics_aggregate_kernel(
    MetricsAggregationDefinition, NativePlanningServicesAttachment);
TaskMetricsBinding bind_native_output_rows_metric(duckdb::Connection &, const execution::metric::SQLMetric::Ptr &);
} // namespace lemo
