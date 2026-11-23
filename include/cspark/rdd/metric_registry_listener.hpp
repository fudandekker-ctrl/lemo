/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/gauge.hpp"
#include "cspark/rdd/listener_timer.hpp"
#include <string>
namespace cspark::metrics {
class MetricRegistryListener {
public:
    virtual ~MetricRegistryListener() = default;
    virtual bool equals(const MetricRegistryListener &other) const { return this == &other; }
    virtual void on_gauge_added(const std::string &, const std::shared_ptr<GaugeMetric> &) = 0;
    virtual void on_gauge_removed(const std::string &) = 0;
    virtual void on_counter_added(const std::string &, const std::shared_ptr<Counter> &) = 0;
    virtual void on_counter_removed(const std::string &) = 0;
    virtual void on_histogram_added(const std::string &, const std::shared_ptr<Histogram> &) = 0;
    virtual void on_histogram_removed(const std::string &) = 0;
    virtual void on_meter_added(const std::string &, const std::shared_ptr<Meter> &) = 0;
    virtual void on_meter_removed(const std::string &) = 0;
    virtual void on_timer_added(const std::string &, const std::shared_ptr<Timer> &) = 0;
    virtual void on_timer_removed(const std::string &) = 0;
};
class MetricRegistryListenerBase : public MetricRegistryListener {
public:
    virtual ~MetricRegistryListenerBase() = 0;
    void on_gauge_added(const std::string &, const std::shared_ptr<GaugeMetric> &) override {}
    void on_gauge_removed(const std::string &) override {}
    void on_counter_added(const std::string &, const std::shared_ptr<Counter> &) override {}
    void on_counter_removed(const std::string &) override {}
    void on_histogram_added(const std::string &, const std::shared_ptr<Histogram> &) override {}
    void on_histogram_removed(const std::string &) override {}
    void on_meter_added(const std::string &, const std::shared_ptr<Meter> &) override {}
    void on_meter_removed(const std::string &) override {}
    void on_timer_added(const std::string &, const std::shared_ptr<Timer> &) override {}
    void on_timer_removed(const std::string &) override {}
};
inline MetricRegistryListenerBase::~MetricRegistryListenerBase() = default;
}
