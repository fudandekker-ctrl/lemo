/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/metrics_source.hpp"
#include "cspark/rdd/metrics_config.hpp"
#include "cspark/rdd/metrics_sink.hpp"
#include "cspark/configuration/time_unit.hpp"
#include <exception>
#include <functional>
#include <mutex>
#include <vector>
namespace cspark::metrics {
class MetricsSourceMutationError : public std::runtime_error {
public:
    MetricsSourceMutationError() : std::runtime_error("mutation occurred during iteration") {}
};
// Source registry and naming used by LiveListenerBus and TaskContext.
// Native class construction is injected at the reflection boundary. Lifecycle
// methods run on the application control thread, as in the source host.
class MetricsSystem : public std::enable_shared_from_this<MetricsSystem> {
public:
    using Sources = std::vector<std::shared_ptr<source::Source>>;
    MetricsSystem(std::string instance, std::shared_ptr<SparkConf> conf,
        std::shared_ptr<MetricsClassLoader> class_loader = {});
    virtual ~MetricsSystem() = default;
    static std::shared_ptr<MetricsSystem> create_metrics_system(std::string, std::shared_ptr<SparkConf>,
        std::shared_ptr<MetricsClassLoader> class_loader = {});
    const std::string instance;
    virtual void register_source(std::shared_ptr<source::Source>);
    virtual void remove_source(std::shared_ptr<source::Source>);
    virtual Sources get_sources_by_name(std::string) const;
    virtual std::string build_registry_name(std::shared_ptr<source::Source>) const;
    virtual void start(bool register_static_sources = true);
    virtual void stop();
    virtual void report();
    std::shared_ptr<LocalProperties> metrics_properties() const { return metrics_config_->properties; }
    static void check_minimal_polling_period(util::TimeUnit, int32_t period);
protected:
    // Source Logging and private registry adapted for native diagnostics and
    // inspection by contract fixtures; no second metric store is introduced.
    virtual void log_registry_conflict(std::exception_ptr) const;
    virtual void log_default_name(const std::string &, const std::string &) const;
    virtual void log_source_error(const std::optional<std::string> &, std::exception_ptr) const;
    virtual void log_sink_error(const std::string &) const;
    virtual void log_not_running() const;
    const std::shared_ptr<MetricRegistry> registry_;
private:
    friend class MetricsSystemTestProbe;
    void register_sources();
    void register_sinks();
    void for_each_sink(const std::function<void(sink::Sink &)> &);
    const std::shared_ptr<SparkConf> conf_;
    const std::shared_ptr<MetricsConfig> metrics_config_;
    const std::shared_ptr<MetricsClassLoader> class_loader_;
    std::vector<std::shared_ptr<sink::Sink>> sinks_;
    uint32_t sinks_mutation_count_ = 0;
    bool running_ = false;
    mutable std::recursive_mutex sources_mutex_;
    Sources sources_;
    uint32_t sources_mutation_count_ = 0;
};
}
