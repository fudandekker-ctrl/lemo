/* C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Apache License, Version 2.0. https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/metrics_source.hpp"
#include "cspark/rdd/local_properties.hpp"
#include <cstddef>
#include <stdexcept>

namespace cspark::metrics::sink {
// Source metrics/sink/Sink.scala; reporter implementations remain separate.
class Sink {
public:
    virtual ~Sink() = default;
    virtual void start() = 0;
    virtual void stop() = 0;
    virtual void report() = 0;
};
class MetricsServlet;
class PrometheusServlet;
}
namespace cspark::metrics {
class MetricsConstructorNotFound : public std::runtime_error {
public:
    using std::runtime_error::runtime_error;
};
// Typed native boundary for Utils.classForName / reflected constructors. The
// provider constructs objects, never owns the MetricsSystem source/sink lists.
class MetricsClassLoader {
public:
    virtual ~MetricsClassLoader() = default;
    virtual std::shared_ptr<source::Source> create_source(const std::string &class_name) = 0;
    virtual std::shared_ptr<sink::Sink> create_sink(const std::string &class_name,
        std::shared_ptr<LocalProperties>, std::shared_ptr<MetricRegistry>) = 0;
    virtual std::shared_ptr<sink::Sink> create_legacy_sink(const std::string &class_name,
        std::shared_ptr<LocalProperties>, std::shared_ptr<MetricRegistry>, std::nullptr_t security_manager) = 0;
};
}
