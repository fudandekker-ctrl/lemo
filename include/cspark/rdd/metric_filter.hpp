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
namespace cspark::metrics {
class MetricFilter {
public:
    using Ptr = std::shared_ptr<const MetricFilter>;
    virtual ~MetricFilter() = default;
    virtual bool matches(const std::string &name, const std::shared_ptr<Metric> &metric) const = 0;
    static Ptr all();
    static Ptr starts_with(std::string prefix);
    static Ptr ends_with(std::string suffix);
    static Ptr contains(std::string text);
};
}
