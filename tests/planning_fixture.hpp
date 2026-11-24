#pragma once
#include "cspark/catalyst/trees/planning_fields.hpp"
#include <utility>
namespace cspark::test {
// Test callers use the same checked factory as production. This helper creates
// neither an owner nor a compatibility graph; every call requires a live frame.
template<class T, class... Args> auto planning_node(Args &&...args) {
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class T, class U> auto planning_cast(const execution::PlanningBorrow<U> &value) {
    auto access = execution::CurrentAccess::get();
    return access.template cast<T>(value);
}
} // namespace cspark::test
