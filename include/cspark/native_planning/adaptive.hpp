#pragma once
#include "cspark/plan/native_adaptive.hpp"
namespace cspark {
// Fresh schema proxies only: no source reads, business SQL or optimization.
// Valid unsupported shapes return nullopt; corrupt graph/contracts throw.
std::optional<NativeAdaptiveJoinProof> inspect_native_adaptive_join(const NativeTaskFragment &fragment);
} // namespace cspark
