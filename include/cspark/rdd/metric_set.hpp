/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/metric.hpp"
#include <memory>
#include <string>
#include <mutex>
#include <unordered_map>
namespace cspark::metrics {
class MetricRegistry;
// Read-only native view of the source ConcurrentMap, retaining its actual storage.
class MetricMapView {
public:
    using Entries = std::unordered_map<std::string, std::shared_ptr<Metric>>;
    explicit MetricMapView(Entries entries = {}) : entries_(std::move(entries)) {}
    std::shared_ptr<Metric> get(const std::string &name) const;
    Entries snapshot() const;
    size_t size() const;
private:
    friend class MetricRegistry;
    mutable std::mutex mutex_;
    Entries entries_;
};
class MetricSet : public Metric {
public:
    virtual std::shared_ptr<const MetricMapView> get_metrics() const = 0;
};
}
