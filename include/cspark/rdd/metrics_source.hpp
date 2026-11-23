/*
 * C++ adaptation of Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
// core/metrics/source/Source.scala:22-25.
#pragma once
#include "cspark/rdd/metric_registry.hpp"
namespace cspark::metrics::source {
class Source {
public:
    virtual ~Source() = default;
    virtual std::string source_name() const = 0;
    virtual std::shared_ptr<MetricRegistry> metric_registry() const = 0;
};
}
