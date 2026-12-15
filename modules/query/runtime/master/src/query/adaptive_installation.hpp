#pragma once

namespace lemo::detail {
// Preserve the existing ownership order: the DAG prepares its replacement
// before invoking output/Job installation, then the caller adopts its current
// plan. Exceptions escape to the existing prepare/abandon fence. This helper
// owns no state and supplies neither rollback nor an injection/observer API.
template <class Outputs, class Job, class Dag, class Current>
void install_adaptive_objects(Outputs &&outputs, Job &&job, Dag &&dag, Current &&current) {
    dag([&] {
        outputs();
        job();
    });
    current();
}
} // namespace lemo::detail
