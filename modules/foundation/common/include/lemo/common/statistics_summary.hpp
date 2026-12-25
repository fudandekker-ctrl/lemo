#pragma once
#include <cstdint>
#include <optional>
#include <limits>

namespace lemo {
// Query-local projections. The caller binds the domain (fixed input or selected
// output). A default summary makes no assertion, even about emptiness.
template<class Count> struct BasicStatisticsSummary {
    std::optional<Count> rows;
    std::optional<Count> stored_bytes;
    std::optional<Count> estimated_rows;
};

// Only use for disjoint output partitions or enumerated bag occurrences.
// Missing/overflowing metrics stay unknown independently for the entire rollup.
template<class Count> class BasicStatisticsRollup {
    using Summary = BasicStatisticsSummary<Count>;
public:
    void add(const Summary &part) {
        if (!started_) {
            total_ = part;
            started_ = true;
            return;
        }
        append(total_.rows, part.rows);
        append(total_.stored_bytes, part.stored_bytes);
        append(total_.estimated_rows, part.estimated_rows);
    }
    Summary result() const { return total_; }
private:
    static void append(std::optional<Count> &total, const std::optional<Count> &value) {
        if (!total || !value) return total.reset();
        if constexpr (std::numeric_limits<Count>::is_bounded) {
            if (*value > std::numeric_limits<Count>::max() - *total) return total.reset();
        }
        *total += *value;
    }
    bool started_ = false;
    Summary total_;
};
using StatisticsSummary = BasicStatisticsSummary<uint64_t>;
using StatisticsRollup = BasicStatisticsRollup<uint64_t>;
} // namespace lemo
