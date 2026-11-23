#pragma once
#include "cspark/plan/physical_types.hpp"
#include <functional>

namespace cspark::physical {
// range is an occurrence index, not a filename: repeated inputs remain repeated.
struct SourceSlice {
    uint32_t range = 0;
    std::optional<ReadRange> rows;
};
struct PhysicalSourcePartition {
    uint32_t id = 0;
    std::vector<SourceSlice> slices;
};
// Borrowed synchronous view of a fixed input domain. No source/field IDs,
// physical-plan claims, snapshot ownership, mutation or latest discovery.
// The caller owns ranges throughout policy/validation; providers may not retain
// this view. Reject both kinds of vector rvalue to prevent a dangling view.
struct SourcePartitionDomain {
    const std::vector<SourceRange> &ranges;
    const bool empty;
    SourcePartitionDomain(const std::vector<SourceRange> &ranges, bool empty) noexcept
        : ranges(ranges), empty(empty) {}
    SourcePartitionDomain(std::vector<SourceRange> &&, bool) = delete;
    SourcePartitionDomain(const std::vector<SourceRange> &&, bool) = delete;
};
using SourceDomainSplitProvider =
    std::function<std::vector<PhysicalSourcePartition>(SourcePartitionDomain)>;
// Same policy and budgets as the FixedSource entry points in rdd.hpp. The
// distinct names preserve unambiguous addresses of the original functions.
std::vector<PhysicalSourcePartition> fixed_source_domain_partitions(SourcePartitionDomain);
std::vector<PhysicalSourcePartition> parquet_source_domain_partitions(SourcePartitionDomain,
    uint64_t target_bytes = 128ULL * 1024 * 1024);
std::vector<PhysicalSourcePartition> pack_source_domain_partitions(SourcePartitionDomain,
    std::vector<PhysicalSourcePartition>, uint64_t target_bytes = 128ULL * 1024 * 1024,
    uint64_t open_cost_bytes = 4ULL * 1024 * 1024, uint32_t minimum_partitions = 1);
void validate_source_domain_partitions(SourcePartitionDomain, const std::vector<PhysicalSourcePartition> &);
} // namespace cspark::physical
