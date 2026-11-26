#pragma once
#include "lemo/catalyst/optimizer/join_selection_helper.hpp"
#include "lemo/catalyst/plans/join_types.hpp"
#include <cstdint>

namespace lemo::execution::joins {
// Fixed Spark 4.0.1 broadcast/stream mapping. These are logical child indices,
// not native Task port numbers, and carry no execution or materialization state.
struct NativeBroadcastJoinSides {
    explicit NativeBroadcastJoinSides(catalyst::BuildSide side)
        : build_index(side == catalyst::BuildLeft ? 0 : 1), stream_index(1 - build_index) {}

    bool supports(const catalyst::JoinType::Ptr &type) const {
        auto access = catalyst::CurrentAccess::get();
        // Cross keeps its explicit-cartesian logical marker while sharing
        // InnerLike's native kernel, output and either-build-side contract.
        if (access.cast<const catalyst::InnerLike>(type)) return true;
        if (build_index == 0) return bool(access.cast<const catalyst::RightOuter>(type));
        return access.cast<const catalyst::LeftOuter>(type) || catalyst::LeftSemiOrAnti::unapply(type) ||
            access.cast<const catalyst::ExistenceJoin>(type) || access.cast<const catalyst::NullableMarkJoin>(type) ||
            access.cast<const catalyst::LeftSingle>(type);
    }

    const uint32_t build_index;
    const uint32_t stream_index;
};
} // namespace lemo::execution::joins
