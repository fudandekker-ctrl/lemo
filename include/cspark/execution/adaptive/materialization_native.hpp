#pragma once
#include "cspark/catalyst/trees/planning_native.hpp"
#include "cspark/rdd/map_output_statistics.hpp"
#include <cstdint>
#include <memory>
#include <vector>

namespace cspark::execution::adaptive {
// The producer mints the immutable statistics and their standard control block
// together. There is no constructor from an outside shared owner/deleter.
class NativeMaterializationMapStats final {
public:
    using Ptr = std::shared_ptr<const ::cspark::MapOutputStatistics>;
    static NativeMaterializationMapStats create(int32_t shuffle, std::vector<uint64_t> bytes) {
        return NativeMaterializationMapStats(std::make_shared<const ::cspark::MapOutputStatistics>(shuffle, std::move(bytes)));
    }
    static NativeMaterializationMapStats null() { return NativeMaterializationMapStats(Ptr{}); }
    const Ptr &value() const noexcept { return value_; }
    bool same_source(const NativeMaterializationMapStats &other) const noexcept {
        return value_ == other.value_ && !value_.owner_before(other.value_) && !other.value_.owner_before(value_);
    }
private:
    explicit NativeMaterializationMapStats(Ptr value) noexcept : value_(std::move(value)) {}
    Ptr value_;
};
} // namespace cspark::execution::adaptive
namespace cspark::catalyst {
template<> struct NativeQualification<execution::adaptive::NativeMaterializationMapStats> {
    static execution::adaptive::NativeMaterializationMapStats prepare(execution::adaptive::NativeMaterializationMapStats value) { return value; }
    static void validate(const execution::adaptive::NativeMaterializationMapStats &) noexcept {}
};
} // namespace cspark::catalyst
