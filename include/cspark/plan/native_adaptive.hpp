#pragma once
#include "cspark/protocol/native_fragment.hpp"
#include <functional>
#include <optional>

namespace cspark {
// Actual fixed-kernel graph facts only. Materialization, selected Attempts,
// generations and adaptive policy remain owned by master.
struct NativeAdaptiveJoinProof {
    uint32_t probe_port = 0, build_port = 0;
    NativeHashKey probe_key, build_key;
    NativeTaskFragment broadcast_fragment;
    // Same payload; ordered keys prove actual left/probe and right/build.
    NativeTaskFragment skew_fragment;
};
using NativeAdaptiveInspector = std::function<std::optional<NativeAdaptiveJoinProof>(const NativeTaskFragment &)>;
} // namespace cspark
