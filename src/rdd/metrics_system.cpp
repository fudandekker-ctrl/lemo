/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/metrics_system.hpp"
#include "cspark/rdd/static_metrics_sources.hpp"
#include "cspark/configuration/internal_config.hpp"
#include <algorithm>
#include <iostream>

namespace cspark::metrics {
MetricsSystem::MetricsSystem(std::string instance, std::shared_ptr<SparkConf> conf,
    std::shared_ptr<MetricsClassLoader> class_loader)
    : instance(std::move(instance)), registry_(std::make_shared<MetricRegistry>()),
      conf_(std::move(conf)), metrics_config_(std::make_shared<MetricsConfig>(conf_)),
      class_loader_(std::move(class_loader)) {
    metrics_config_->initialize();
}
std::shared_ptr<MetricsSystem> MetricsSystem::create_metrics_system(
    std::string instance, std::shared_ptr<SparkConf> conf, std::shared_ptr<MetricsClassLoader> class_loader) {
    return std::make_shared<MetricsSystem>(std::move(instance), std::move(conf), std::move(class_loader));
}
std::string MetricsSystem::build_registry_name(std::shared_ptr<source::Source> source) const {
    const auto keep_alive = weak_from_this().lock();
    const auto &package = internal::config::Package::get();
    auto metrics_namespace = conf_->get(*package.metrics_namespace);
    if (!metrics_namespace) metrics_namespace = conf_->get_option("spark.app.id");
    const auto executor = conf_->get(*package.executor_id);
    if (!source) throw std::logic_error("null Source in registry naming");
    const auto default_name = MetricRegistry::name({source->source_name()});
    if (instance == "driver" || instance == "executor") {
        if (metrics_namespace && executor)
            return MetricRegistry::name({metrics_namespace, executor, source->source_name()});
        if (!metrics_namespace) log_default_name(default_name, "spark.metrics.namespace or spark.app.id");
        if (!executor) log_default_name(default_name, "spark.executor.id");
    }
    return default_name;
}
MetricsSystem::Sources MetricsSystem::get_sources_by_name(std::string name) const {
    const auto keep_alive = weak_from_this().lock();
    std::lock_guard<std::recursive_mutex> guard(sources_mutex_);
    Sources result;
    const auto expected = sources_mutation_count_;
    size_t index = 0;
    // Scala 2.13.16 ArrayBuffer.filter uses a checked view iterator. Test at
    // hasNext (including the final one), and hold the element across callbacks.
    for (;;) {
        if (expected != sources_mutation_count_) throw MetricsSourceMutationError();
        if (index == sources_.size()) break;
        const auto source = sources_[index++];
        if (!source) throw std::invalid_argument("null Source in MetricsSystem source list");
        if (source->source_name() == name) result.push_back(source);
    }
    return result;
}
void MetricsSystem::register_source(std::shared_ptr<source::Source> source) {
    const auto keep_alive = weak_from_this().lock();
    {
        std::lock_guard<std::recursive_mutex> guard(sources_mutex_);
        ++sources_mutation_count_; // ArrayBuffer.addOne, before allocation.
        sources_.push_back(source);
        ++sources_mutation_count_; // ArrayBuffer.update of the appended element.
    }
    // Source append is committed before registry work and is not rolled back on
    // collision or any other failure. Keep registration outside the list monitor.
    if (!source) throw std::invalid_argument("null Source in MetricsSystem registration");
    try {
        const auto name = build_registry_name(source);
        const auto child = source->metric_registry();
        if (!child) throw std::logic_error("null Source metric registry");
        registry_->register_metric(name, child);
    } catch (const std::invalid_argument &) {
        log_registry_conflict(std::current_exception());
    }
}
void MetricsSystem::remove_source(std::shared_ptr<source::Source> source) {
    const auto keep_alive = weak_from_this().lock();
    {
        std::lock_guard<std::recursive_mutex> guard(sources_mutex_);
        const auto found = std::find(sources_.begin(), sources_.end(), source);
        if (found != sources_.end()) {
            sources_.erase(found);
            ++sources_mutation_count_; // ArrayBuffer.reduceToSize.
        }
    }
    if (!source) throw std::invalid_argument("null Source in MetricsSystem removal");
    const auto name = build_registry_name(source);
    registry_->remove_matching(*MetricFilter::starts_with(name));
}
void MetricsSystem::check_minimal_polling_period(util::TimeUnit unit, int32_t period) {
    if (util::TimeUnit::SECONDS.convert(period, unit) < 1)
        throw std::invalid_argument("Polling period below minimal one second");
}
void MetricsSystem::start(bool register_static_sources) {
    const auto keep_alive = weak_from_this().lock();
    if (running_) throw std::invalid_argument("Attempting to start a MetricsSystem that is already running");
    running_ = true;
    if (register_static_sources) {
        for (const auto &source : source::StaticSources::all_sources()) register_source(source);
        register_sources();
    }
    register_sinks();
    for_each_sink([](sink::Sink &sink) { sink.start(); });
}
void MetricsSystem::stop() {
    const auto keep_alive = weak_from_this().lock();
    if (running_) {
        for_each_sink([](sink::Sink &sink) { sink.stop(); });
        registry_->remove_matching(*MetricFilter::all());
    } else {
        log_not_running();
    }
    running_ = false;
}
void MetricsSystem::report() {
    const auto keep_alive = weak_from_this().lock();
    for_each_sink([](sink::Sink &sink) { sink.report(); });
}
void MetricsSystem::for_each_sink(const std::function<void(sink::Sink &)> &f) {
    const auto expected = sinks_mutation_count_;
    size_t index = 0;
    for (;;) {
        if (expected != sinks_mutation_count_) throw MetricsSourceMutationError();
        if (index == sinks_.size()) break;
        const auto sink = sinks_[index++];
        if (!sink) throw std::logic_error("null MetricsSystem sink");
        f(*sink);
    }
}
void MetricsSystem::register_sources() {
    const auto configs = metrics_config_->sub_properties(metrics_config_->get_instance(instance),
        std::regex("^source\\.(.+)\\.(.+)"));
    for (const auto &entry : configs) {
        const auto class_name = entry.second->get_property("class");
        // Missing native construction is an unported capability, not a source
        // constructor failure to log and silently omit.
        if (class_name && !class_loader_) throw UnsupportedMetricsPath("MetricsSystem source class loader unavailable");
        try {
            if (!class_name) throw std::invalid_argument("source class is null");
            const auto source = class_loader_->create_source(*class_name);
            if (!source) throw std::logic_error("source constructor returned null");
            register_source(source);
        } catch (const UnsupportedMetricsPath &) { throw; }
        catch (const std::bad_alloc &) { throw; }
        catch (const std::exception &) { log_source_error(class_name, std::current_exception()); }
    }
}
void MetricsSystem::register_sinks() {
    const auto configs = metrics_config_->sub_properties(metrics_config_->get_instance(instance),
        std::regex("^sink\\.(.+)\\.(.+)"));
    for (const auto &entry : configs) {
        const auto class_name = entry.second->get_property("class");
        if (!class_name) continue;
        try {
            if (entry.first == "servlet" || entry.first == "prometheusServlet")
                throw UnsupportedMetricsPath("MetricsSystem native servlet construction/handlers unavailable");
            if (!class_loader_) throw UnsupportedMetricsPath("MetricsSystem sink class loader unavailable");
            std::shared_ptr<sink::Sink> sink;
            try {
                sink = class_loader_->create_sink(*class_name, entry.second, registry_);
            } catch (const MetricsConstructorNotFound &) {
                sink = class_loader_->create_legacy_sink(*class_name, entry.second, registry_, nullptr);
            }
            if (!sink) throw std::logic_error("sink constructor returned null");
            ++sinks_mutation_count_;
            sinks_.push_back(std::move(sink));
            ++sinks_mutation_count_;
        } catch (const std::bad_alloc &) { throw; }
        catch (const std::exception &) {
            log_sink_error(*class_name);
            throw;
        }
    }
}
void MetricsSystem::log_registry_conflict(std::exception_ptr error) const {
    try { if (error) std::rethrow_exception(error); }
    catch (const std::exception &e) { std::clog << "Metrics already registered: " << e.what() << '\n'; }
}
void MetricsSystem::log_default_name(const std::string &name, const std::string &missing) const {
    std::clog << "Using default name " << name << " for source because " << missing << " is not set.\n";
}
void MetricsSystem::log_source_error(const std::optional<std::string> &name, std::exception_ptr error) const {
    std::clog << "Source class " << name.value_or("null") << " cannot be instantiated";
    try { if (error) std::rethrow_exception(error); }
    catch (const std::exception &e) { std::clog << ": " << e.what(); }
    std::clog << '\n';
}
void MetricsSystem::log_sink_error(const std::string &name) const {
    std::clog << "Sink class " << name << " cannot be instantiated\n";
}
void MetricsSystem::log_not_running() const {
    std::clog << "Stopping a MetricsSystem that is not running\n";
}
}
