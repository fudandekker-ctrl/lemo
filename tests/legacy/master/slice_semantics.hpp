#pragma once
#include "cspark/plan/bound_plan.hpp"
namespace cspark {
// Constant top-level and independent-scope bounds. Captured bounds remain owned
// Slice metadata until domain decorrelation supplies their lexical values.
BoundPlan lower_bound_slice_semantics(const BoundPlan &plan);
}
