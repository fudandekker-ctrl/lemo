#pragma once
#include "lemo/catalyst/trees/planning_callable.hpp"
#include "lemo/plan/source_partitions.hpp"
#include "lemo/common/source_snapshot.hpp"
#include <map>

namespace lemo::catalyst {
// These exact descriptors contain only native strings, integers, optionals and
// vectors. Qualification does not add a second source-domain validation policy.
template<> struct NativeQualification<std::vector<physical::SourceRange>> {
    static std::vector<physical::SourceRange> prepare(std::vector<physical::SourceRange> value) { return value; }
    static void validate(const std::vector<physical::SourceRange> &) {}
};
template<> struct NativeQualification<physical::PhysicalSourcePartition> {
    static physical::PhysicalSourcePartition prepare(physical::PhysicalSourcePartition value) { return value; }
    static void validate(const physical::PhysicalSourcePartition &) {}
};
}
namespace lemo {
struct NativeFixedPartitionValues {
    uint32_t field_id;
    SourceSnapshot snapshot;
    std::map<std::string, std::optional<int64_t>> values;
};
using NativeFixedPartitionCatalog = std::map<std::string, NativeFixedPartitionValues>;

using NativeFixedSplitProvider = catalyst::PlanningClosure<std::vector<physical::PhysicalSourcePartition>(physical::SourcePartitionDomain)>;
} // namespace lemo
