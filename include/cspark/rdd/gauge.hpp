/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/metric.hpp"
#include <memory>
#include <optional>
namespace cspark::metrics {
// Erased Gauge<?> kind; value types remain at the typed C++ boundary, not in a codec.
class GaugeMetric : public Metric { public: virtual ~GaugeMetric() = 0; };
inline GaugeMetric::~GaugeMetric() = default;
template<class T> class Gauge : public GaugeMetric {
public:
    virtual std::optional<T> get_value() const = 0;
};
template<class T> class SettableGauge : public Gauge<T> {
public:
    virtual void set_value(std::optional<T> value) = 0;
};
template<class T> class DefaultSettableGauge : public SettableGauge<T> {
public:
    explicit DefaultSettableGauge(std::optional<T> value = {})
        : value_(std::make_shared<const std::optional<T>>(std::move(value))) {}
    DefaultSettableGauge(const DefaultSettableGauge &) = delete;
    DefaultSettableGauge &operator=(const DefaultSettableGauge &) = delete;
    void set_value(std::optional<T> value) override {
        auto next = std::make_shared<const std::optional<T>>(std::move(value));
        auto previous = std::atomic_exchange(&value_, std::move(next));
        // Release previous native values outside the atomic publication operation.
    }
    std::optional<T> get_value() const override { auto current = std::atomic_load(&value_);return *current; }
private:
    std::shared_ptr<const std::optional<T>> value_;
};
}
