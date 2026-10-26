#pragma once
#include "cspark/plan/bound_plan.hpp"

namespace cspark {
// Private adapter factory: canonical encoding and independent full decoding,
// retaining those exact bytes rather than encoding the decoded graph again.
void *retain_pg_graph_plan(const BoundPlan &plan);
}
