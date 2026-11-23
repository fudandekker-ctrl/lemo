/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/exponentially_decaying_reservoir.hpp"
#include "metric_primitives.hpp"
#include <algorithm>
#include <cmath>
#include <random>
#include <stdexcept>
#include <unordered_map>
namespace cspark::metrics {
namespace {
struct LockDepth { size_t reads = 0, writes = 0; };
thread_local std::unordered_map<const ExponentiallyDecayingReservoir *, LockDepth> lock_depths;
std::shared_ptr<Clock> require_clock(std::shared_ptr<Clock> clock) {
    if (!clock) throw std::invalid_argument("null Reservoir Clock");
    return clock;
}
}
class ExponentiallyDecayingReservoir::ReadGuard {
public:
    explicit ReadGuard(ExponentiallyDecayingReservoir &owner) : owner_(&owner) {
        auto position = lock_depths.try_emplace(owner_, LockDepth{}).first;
        if (!position->second.reads && !position->second.writes) {
            try { lock_ = std::shared_lock<std::shared_mutex>(owner.scale_mutex_); }
            catch (...) { lock_depths.erase(position);throw; }
        }
        ++position->second.reads;
    }
    ~ReadGuard() {
        auto it = lock_depths.find(owner_);--it->second.reads;
        if (!it->second.reads && !it->second.writes) lock_depths.erase(it);
    }
private:
    const ExponentiallyDecayingReservoir *owner_;
    std::shared_lock<std::shared_mutex> lock_;
};
class ExponentiallyDecayingReservoir::WriteGuard {
public:
    explicit WriteGuard(ExponentiallyDecayingReservoir &owner) : owner_(&owner) {
        auto position = lock_depths.try_emplace(owner_, LockDepth{}).first;
        if (!position->second.writes) {
            if (position->second.reads) throw std::logic_error("Reservoir read-to-write lock upgrade is not supported");
            try { lock_ = std::unique_lock<std::shared_mutex>(owner.scale_mutex_); }
            catch (...) { lock_depths.erase(position);throw; }
        }
        ++position->second.writes;
    }
    ~WriteGuard() {
        auto it = lock_depths.find(owner_);--it->second.writes;
        if (!it->second.reads && !it->second.writes) lock_depths.erase(it);
    }
private:
    const ExponentiallyDecayingReservoir *owner_;
    std::unique_lock<std::shared_mutex> lock_;
};
bool ExponentiallyDecayingReservoir::DoubleLess::operator()(double left, double right) const {
    return detail::compare_double(left, right) < 0;
}
ExponentiallyDecayingReservoir::ExponentiallyDecayingReservoir()
    : ExponentiallyDecayingReservoir(1028, 0.015) {}
ExponentiallyDecayingReservoir::ExponentiallyDecayingReservoir(int32_t size, double alpha)
    : ExponentiallyDecayingReservoir(size, alpha, Clock::default_clock()) {}
ExponentiallyDecayingReservoir::ExponentiallyDecayingReservoir(int32_t size, double alpha, std::shared_ptr<Clock> clock)
    : alpha_(alpha), size_(size), clock_(require_clock(std::move(clock))),
      start_time_(current_time_in_seconds()), last_scale_tick_(clock_->get_tick()) {}
int32_t ExponentiallyDecayingReservoir::size() const {
    const auto count = std::min<int64_t>(size_, detail::signed_long(count_.load()));
    const auto bits = static_cast<uint32_t>(count);
    return bits <= uint32_t(INT32_MAX) ? static_cast<int32_t>(bits) : -1 - static_cast<int32_t>(UINT32_MAX - bits);
}
int64_t ExponentiallyDecayingReservoir::current_time_in_seconds() const { return clock_->get_time() / 1000; }
double ExponentiallyDecayingReservoir::random_double() {
    static thread_local std::mt19937_64 generator{std::random_device{}()};
    return static_cast<double>(generator() >> 11) * 0x1.0p-53;
}
void ExponentiallyDecayingReservoir::update(int64_t value) { update(value, current_time_in_seconds()); }
void ExponentiallyDecayingReservoir::update(int64_t value, int64_t timestamp) {
    rescale_if_needed();
    ReadGuard guard(*this);
    const auto item_weight = std::exp(alpha_ * static_cast<double>(detail::subtract(timestamp, start_time_.load())));
    const WeightedSnapshot::WeightedSample sample{value, item_weight};
    const auto priority = item_weight / random_double();
    const auto new_count = detail::signed_long(count_.fetch_add(1) + uint64_t(1));
    bool empty;
    { std::lock_guard<std::mutex> lock(values_mutex_);empty = values_.empty(); }
    if (new_count <= size_ || empty) {
        std::lock_guard<std::mutex> lock(values_mutex_);
        values_.erase(priority);values_.emplace(priority, sample);
    } else {
        double first;
        { std::lock_guard<std::mutex> lock(values_mutex_);first = values_.begin()->first; }
        bool inserted = false;
        if (first < priority) {
            std::lock_guard<std::mutex> lock(values_mutex_);inserted = values_.emplace(priority, sample).second;
        }
        if (inserted) for (;;) {
            std::lock_guard<std::mutex> lock(values_mutex_);
            if (values_.erase(first)) break;
            if (values_.empty()) throw std::logic_error("Reservoir has no first sample");
            first = values_.begin()->first;
        }
    }
}
void ExponentiallyDecayingReservoir::rescale_if_needed() {
    const auto now = clock_->get_tick();
    const auto last_tick = last_scale_tick_.load();
    if (detail::subtract(now, last_tick) >= rescale_threshold_) rescale(now, last_tick);
}
std::shared_ptr<Snapshot> ExponentiallyDecayingReservoir::get_snapshot() {
    rescale_if_needed();
    ReadGuard guard(*this);
    std::vector<WeightedSnapshot::WeightedSample> samples;
    { std::lock_guard<std::mutex> lock(values_mutex_);for (const auto &value : values_) samples.push_back(value.second); }
    return std::make_shared<WeightedSnapshot>(std::move(samples));
}
void ExponentiallyDecayingReservoir::rescale(int64_t now, int64_t last_tick) {
    WriteGuard guard(*this);
    if (!last_scale_tick_.compare_exchange_strong(last_tick, now)) return;
    const auto old_start = start_time_.load();
    start_time_.store(current_time_in_seconds());
    const auto factor = std::exp(-alpha_ * static_cast<double>(detail::subtract(start_time_.load(), old_start)));
    if (detail::compare_double(factor, 0) == 0) {
        std::lock_guard<std::mutex> lock(values_mutex_);values_.clear();
    } else {
        std::vector<double> keys;
        { std::lock_guard<std::mutex> lock(values_mutex_);for (const auto &value : values_) keys.push_back(value.first); }
        for (const auto key : keys) {
            // The exclusive scale lock prevents any regular usage here.
            const auto sample = values_.at(key);values_.erase(key);
            const WeightedSnapshot::WeightedSample replacement{sample.value, sample.weight * factor};
            if (detail::compare_double(replacement.weight, 0) == 0) continue;
            const auto scaled_key = key * factor;
            values_.erase(scaled_key);values_.emplace(scaled_key, replacement);
        }
    }
    count_.store(static_cast<uint64_t>(values_.size()));
}
}
