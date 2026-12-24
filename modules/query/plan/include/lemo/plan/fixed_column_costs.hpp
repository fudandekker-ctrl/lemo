#pragma once
#include "lemo/common/ndv.hpp"
#include "lemo/common/source_snapshot.hpp"
#include <map>
#include <string>
#include <vector>

namespace lemo {
// Request-local, whole-table estimates for Catalyst only. Never stored in
// TableStatistics, serialized to a worker, or used to prune a scan.
struct FixedColumnCosts {
    SourceSnapshot snapshot;
    uint64_t rows;
    std::vector<std::string> files;
    struct Counts {
        NdvEstimate ndv;
        uint64_t nulls;
    };
    std::map<uint32_t, Counts> columns;
};
using FixedCostCatalog = std::map<std::string, FixedColumnCosts>;
} // namespace lemo
