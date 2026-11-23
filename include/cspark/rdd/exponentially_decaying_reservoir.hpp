/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/clock.hpp"
#include "cspark/rdd/reservoir.hpp"
#include "cspark/rdd/weighted_snapshot.hpp"
#include <atomic>
#include <map>
#include <mutex>
#include <shared_mutex>
namespace cspark::metrics {
class ExponentiallyDecayingReservoir : public Reservoir {
public:
    ExponentiallyDecayingReservoir();
    ExponentiallyDecayingReservoir(int32_t size, double alpha);
    ExponentiallyDecayingReservoir(int32_t size, double alpha, std::shared_ptr<Clock> clock);
    int32_t size() const override;
    void update(int64_t value) override;
    void update(int64_t value, int64_t timestamp);
    std::shared_ptr<Snapshot> get_snapshot() override;
private:
    class ReadGuard;
    class WriteGuard;
    struct DoubleLess { bool operator()(double left, double right) const; };
    static constexpr int64_t rescale_threshold_ = 3600000000000LL;
    int64_t current_time_in_seconds() const;
    void rescale_if_needed();
    void rescale(int64_t now, int64_t last_tick);
    static double random_double();
    // Each operation of the native ordered map replaces one concurrent-map operation.
    std::map<double, WeightedSnapshot::WeightedSample, DoubleLess> values_;
    mutable std::mutex values_mutex_;
    mutable std::shared_mutex scale_mutex_;
    const double alpha_;
    const int32_t size_;
    const std::shared_ptr<Clock> clock_;
    std::atomic<uint64_t> count_{0};
    std::atomic<int64_t> start_time_;
    std::atomic<int64_t> last_scale_tick_;
};
}
