// Closed hint metadata from Spark 4.0.1 hints.scala; no error-handler callbacks.
#pragma once
#include "cspark/catalyst/plans/logical/hints.hpp"
#include "cspark/catalyst/trees/planning_native.hpp"
#include <stdexcept>
namespace cspark::catalyst {
template<> struct NativeQualification<HintInfo> {
    static HintInfo prepare(HintInfo hint) noexcept { return hint; }
    static void validate(const HintInfo &hint) {
        if (!hint.strategy) return;
        const auto strategy = *hint.strategy;
        if (strategy != BROADCAST && strategy != SHUFFLE_MERGE && strategy != SHUFFLE_HASH &&
                strategy != SHUFFLE_REPLICATE_NL && strategy != NO_BROADCAST_HASH &&
                strategy != PREFER_SHUFFLE_HASH && strategy != NO_BROADCAST_AND_REPLICATION)
            throw std::invalid_argument("unqualified planning join hint strategy");
    }
};
template<> struct NativeQualification<JoinHint> {
    static JoinHint prepare(JoinHint hint) noexcept { return hint; }
    static void validate(const JoinHint &hint) {
        if (hint.left_hint) NativeQualification<HintInfo>::validate(*hint.left_hint);
        if (hint.right_hint) NativeQualification<HintInfo>::validate(*hint.right_hint);
    }
};
} // namespace cspark::catalyst
