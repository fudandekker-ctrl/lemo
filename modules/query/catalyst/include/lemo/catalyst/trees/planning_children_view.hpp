#pragma once
#include "lemo/execution/planning_member_view.hpp"

namespace lemo::catalyst {
// Tree families use the heap-owned generic parent-pin view without a reverse dependency.
template<class T> using PlanningChildrenView = execution::PlanningMemberView<T>;
}
