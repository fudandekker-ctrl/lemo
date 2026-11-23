/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
// Native Timer and Context used directly by ListenerBus; Context destruction does not stop.
#pragma once
#include "cspark/rdd/meter.hpp"
#include "cspark/rdd/histogram.hpp"
namespace cspark::metrics {
class Timer : public Metered, public Sampling, public std::enable_shared_from_this<Timer> {
public:
    class Context {
    public:
        virtual ~Context() = default;
        virtual int64_t stop() = 0;
        virtual void close() { stop(); }
    };
    Timer();
    explicit Timer(std::shared_ptr<Reservoir> reservoir);
    Timer(std::shared_ptr<Reservoir> reservoir, std::shared_ptr<Clock> clock);
    Timer(std::shared_ptr<Meter> meter, std::shared_ptr<Histogram> histogram, std::shared_ptr<Clock> clock);
    virtual ~Timer() = default;
    Timer(const Timer &) = delete;
    Timer &operator=(const Timer &) = delete;
    virtual void update(int64_t duration, util::TimeUnit unit);
    virtual std::unique_ptr<Context> time();
    int64_t get_count() const override;
    double get_fifteen_minute_rate() override;
    double get_five_minute_rate() override;
    double get_mean_rate() override;
    double get_one_minute_rate() override;
    std::shared_ptr<Snapshot> get_snapshot() override;
private:
    class TimingContext;
    const std::shared_ptr<Meter> meter_;
    const std::shared_ptr<Histogram> histogram_;
    const std::shared_ptr<Clock> clock_;
};
}
