// C++ adaptation of Spark 4.0.1 AdaptiveSparkPlanExec.currentStageId,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Per controller, not a
// process-wide counter or the shared AdaptiveExecutionContext stage cache.
#pragma once
#include "lemo/catalyst/trees/planning_fields.hpp"
#include <cstdint>
#include <limits>
#include <stdexcept>
namespace lemo::execution::adaptive {
class QueryStageIdGenerator final : public PlanningHeapObject {
    struct GCArgs {};
    friend struct catalyst::NodeFactory<QueryStageIdGenerator>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {}; }
public:
    using Ptr = PlanningBorrow<const QueryStageIdGenerator>;
    QueryStageIdGenerator(PlanningOwnerAccess &access, GCArgs &&) noexcept : PlanningHeapObject(access) {}
    int32_t current_id() const {
        (void)CurrentAccess::get();
        // Retain the existing native observer's no-wrap bound. Exhaustion is
        // not permission to reuse an identity or cast an EP/RDD identifier.
        if (next_ == std::numeric_limits<int32_t>::max())
            throw std::overflow_error("native AQE query Stage id overflow");
        return next_;
    }
    int32_t next_id() const {
        const auto id = current_id();
        ++next_;
        return id;
    }
private:
    mutable int32_t next_ = 0;
};
} // namespace lemo::execution::adaptive
