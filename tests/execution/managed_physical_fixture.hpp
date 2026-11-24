#pragma once

#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/execution/planning_heap.hpp"
#include <utility>

namespace cspark::test::physical {
template<class T, class... Args> auto make(Args &&...args) {
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<T>::make(access, std::forward<Args>(args)...);
}
template<class T, class U> auto cast(const execution::PlanningBorrow<U> &value) {
    return execution::CurrentAccess::get().template cast<const T>(value);
}
template<class F> void owner_run(F &&action) {
    execution::PlanningHeapHost host;
    host.invoke([action = std::forward<F>(action)](execution::PlanningOwnerAccess &) mutable { action(); });
    host.collect();
    host.close();
}
// Managed identity token: copies of a fixture share this exact object, while
// independently constructed fixtures receive distinct identity.
class Identity final : public execution::PlanningHeapObject {
    struct GCArgs {};
    friend struct catalyst::NodeFactory<Identity>;
    static GCArgs prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    Identity(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
};
} // namespace cspark::test::physical
