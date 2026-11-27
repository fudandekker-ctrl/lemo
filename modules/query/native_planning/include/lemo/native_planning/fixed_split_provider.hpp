#pragma once
#include "lemo/catalyst/trees/planning_callable.hpp"
#include "lemo/plan/source_partitions.hpp"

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
using NativeFixedSplitProvider = catalyst::PlanningClosure<std::vector<physical::PhysicalSourcePartition>(physical::SourcePartitionDomain)>;
} // namespace lemo
