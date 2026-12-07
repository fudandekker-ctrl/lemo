#pragma once

#include "lemo/execution/spark_plan.hpp"

namespace lemo::execution::detail {
void require_native_rdd_plan(const SparkPlan::Ptr &root);
}
