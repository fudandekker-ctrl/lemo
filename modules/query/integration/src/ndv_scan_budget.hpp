#pragma once
#include <chrono>
#include <cstdint>

namespace lemo::ndv_detail {
// Owned by the single dispatcher. A window starts at dispatch, after all
// metadata calls. Failed scans retain their charge.
class ScanBudget {
public:
    using Clock = std::chrono::steady_clock;
    ScanBudget(uint64_t rows, uint64_t files, std::chrono::milliseconds window)
        : max_rows_(rows), max_files_(files), window_(window) {}

    bool charge(Clock::time_point now, uint64_t rows, uint64_t files) {
        if (now >= reset_) {
            reset_ = now + window_;
            rows_ = files_ = 0;
        }
        if (rows > max_rows_ - rows_ || files > max_files_ - files_) return false;
        rows_ += rows;
        files_ += files;
        return true;
    }
    Clock::time_point reset() const { return reset_; }

private:
    const uint64_t max_rows_, max_files_;
    const std::chrono::milliseconds window_;
    Clock::time_point reset_ = Clock::time_point::min();
    uint64_t rows_ = 0, files_ = 0;
};
} // namespace lemo::ndv_detail
