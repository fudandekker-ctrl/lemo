#pragma once

#include "lemo/common/statistics.hpp"

namespace lemo {

// In-memory comparison only. The source owner must identify an immutable
// revision and the complete input bag (including slices), not just a path.
struct NdvIdentity {
    std::string source;
    std::string revision;
    std::string coverage;
    uint32_t field_id = 0;
    LogicalType type;
    std::string algorithm;
    std::string version;
};

struct NdvEstimate {
    NdvIdentity identity;
    uint64_t value = 0;
};

enum class NdvKind { Unknown, Exact, Approximate };

inline bool statistics_value_known(StatisticsEvidence evidence) {
    return evidence.unavailable == StatisticsUnavailable::None &&
        (evidence.origin == StatisticsOrigin::Provided || evidence.origin == StatisticsOrigin::ParquetFooter ||
         evidence.origin == StatisticsOrigin::FullScan || evidence.origin == StatisticsOrigin::Derived);
}

// Keep approximate values outside ColumnStatistics and its fact-only consumers.
class Ndv {
public:
    static Ndv source(const TableStatistics &input, const LogicalField &field);
    static Ndv estimate(const NdvEstimate &candidate, const NdvIdentity &expected,
                        uint64_t rows, uint64_t nulls);

    NdvKind kind() const { return kind_; }
    StatisticsEvidence evidence() const { return evidence_; }
    std::optional<uint64_t> exact() const { return kind_ == NdvKind::Exact ? value_ : std::nullopt; }
    std::optional<uint64_t> for_cost() const { return value_; }

private:
    Ndv(NdvKind kind, StatisticsEvidence evidence, std::optional<uint64_t> value)
        : kind_(kind), evidence_(evidence), value_(value) {}
    static Ndv unknown(StatisticsOrigin origin, StatisticsUnavailable reason);
    NdvKind kind_;
    StatisticsEvidence evidence_;
    std::optional<uint64_t> value_;
};
} // namespace lemo
