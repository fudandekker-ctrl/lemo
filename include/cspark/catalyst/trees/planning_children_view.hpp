#pragma once
#include "cspark/execution/planning_member_view.hpp"

namespace cspark::catalyst {
// Tree families use the heap-owned generic parent-pin view without a reverse dependency.
template<class T> using PlanningChildrenView = execution::PlanningMemberView<T>;
}
