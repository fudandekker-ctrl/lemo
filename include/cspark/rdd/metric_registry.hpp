/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/metric_set.hpp"
#include "cspark/rdd/metric_filter.hpp"
#include "cspark/rdd/metric_registry_listener.hpp"
#include <any>
#include <functional>
#include <map>
#include <set>
#include <stdexcept>
#include <typeinfo>
#include <type_traits>
#include <vector>
namespace cspark::metrics {
template<class T> class SortedMetricSnapshot {
public:
    using Entries = std::map<std::string, std::shared_ptr<T>>;
    explicit SortedMetricSnapshot(Entries entries) : entries_(std::move(entries)) {}
    const Entries &entries() const { return entries_; }
    std::shared_ptr<T> get(const std::string &name) const {
        const auto it = entries_.find(name);return it == entries_.end() ? nullptr : it->second;
    }
    size_t size() const { return entries_.size(); }
private:
    const Entries entries_;
};
class MetricNameSnapshot {
public:
    explicit MetricNameSnapshot(std::set<std::string> names) : names_(std::move(names)) {}
    const std::set<std::string> &values() const { return names_; }
private:
    const std::set<std::string> names_;
};
class MetricRegistry : public MetricSet, public std::enable_shared_from_this<MetricRegistry> {
public:
    using ListenerPtr = std::shared_ptr<MetricRegistryListener>;
    MetricRegistry();
    MetricRegistry(const MetricRegistry &) = delete;
    MetricRegistry &operator=(const MetricRegistry &) = delete;
    static std::string name(const std::vector<std::optional<std::string>> &parts);
    static std::string name(const std::type_info &type, const std::vector<std::optional<std::string>> &parts = {});
    template<class T> std::shared_ptr<T> register_metric(const std::string &name, std::shared_ptr<T> metric) {
        static_assert(std::is_base_of_v<Metric, T>);
        register_metric_impl(name, metric);return metric;
    }
    template<class T> std::shared_ptr<T> register_gauge(const std::string &name, std::shared_ptr<T> metric) {
        static_assert(std::is_base_of_v<GaugeMetric, T>);return register_metric(name, std::move(metric));
    }
    void register_all(const MetricSet &metrics, std::optional<std::string> prefix = {});
    std::shared_ptr<Counter> counter(const std::string &name);
    std::shared_ptr<Counter> counter(const std::string &name, const std::function<std::shared_ptr<Counter>()> &supplier);
    std::shared_ptr<Histogram> histogram(const std::string &name);
    std::shared_ptr<Histogram> histogram(const std::string &name, const std::function<std::shared_ptr<Histogram>()> &supplier);
    std::shared_ptr<Meter> meter(const std::string &name);
    std::shared_ptr<Meter> meter(const std::string &name, const std::function<std::shared_ptr<Meter>()> &supplier);
    std::shared_ptr<Timer> timer(const std::string &name);
    std::shared_ptr<Timer> timer(const std::string &name, const std::function<std::shared_ptr<Timer>()> &supplier);
    std::shared_ptr<GaugeMetric> gauge(const std::string &name);
    std::shared_ptr<GaugeMetric> gauge(const std::string &name, const std::function<std::shared_ptr<GaugeMetric>()> &supplier);
    bool remove(const std::string &name);
    void remove_matching(const MetricFilter &filter);
    void add_listener(ListenerPtr listener);
    void remove_listener(const ListenerPtr &listener);
    std::shared_ptr<const MetricMapView> get_metrics() const override { return metrics_; }
    MetricNameSnapshot get_names() const;
    SortedMetricSnapshot<GaugeMetric> get_gauges(MetricFilter::Ptr filter = MetricFilter::all()) const { return filtered<GaugeMetric>(filter); }
    SortedMetricSnapshot<Counter> get_counters(MetricFilter::Ptr filter = MetricFilter::all()) const { return filtered<Counter>(filter); }
    SortedMetricSnapshot<Histogram> get_histograms(MetricFilter::Ptr filter = MetricFilter::all()) const { return filtered<Histogram>(filter); }
    SortedMetricSnapshot<Meter> get_meters(MetricFilter::Ptr filter = MetricFilter::all()) const { return filtered<Meter>(filter); }
    SortedMetricSnapshot<Timer> get_timers(MetricFilter::Ptr filter = MetricFilter::all()) const { return filtered<Timer>(filter); }
private:
    using Listeners = std::vector<ListenerPtr>;
    using ListenerSnapshot = std::shared_ptr<const Listeners>;
    class ChildRegistryListener;
    void register_metric_impl(const std::string &, const std::shared_ptr<Metric> &);
    void append_listener(const ListenerPtr &);
    void replay_listener(const ListenerPtr &);
    void on_metric_added(const std::string &, const std::shared_ptr<Metric> &);
    void on_metric_removed(const std::string &, const std::shared_ptr<Metric> &);
    static void notify_added(const ListenerPtr &, const std::string &, const std::shared_ptr<Metric> &);
    static void notify_removed(const ListenerPtr &, const std::string &, const std::shared_ptr<Metric> &);
    bool reaches_registry(const MetricRegistry *target, std::vector<ListenerSnapshot> &keep_alive) const;
    static void require_sortable_name(const std::string &);
    template<class T> std::shared_ptr<T> get_or_add(const std::string &key, const std::function<std::shared_ptr<T>()> &supplier) {
        auto current = metrics_->get(key);
        if (auto typed = std::dynamic_pointer_cast<T>(current)) return typed;
        if (!current) {
            try { return register_metric(key, supplier()); }
            catch (const std::invalid_argument &) {
                if (auto added = std::dynamic_pointer_cast<T>(metrics_->get(key))) return added;
            }
        }
        throw std::invalid_argument(key + " is already used for a different type of metric");
    }
    template<class T> SortedMetricSnapshot<T> filtered(const MetricFilter::Ptr &filter) const {
        typename SortedMetricSnapshot<T>::Entries result;
        for (const auto &entry : metrics_->snapshot()) if (auto typed = std::dynamic_pointer_cast<T>(entry.second)) {
            if (!filter) throw std::logic_error("null MetricFilter");
            if (filter->matches(entry.first, entry.second)) {
                require_sortable_name(entry.first);result.emplace(entry.first, std::move(typed));
            }
        }
        return SortedMetricSnapshot<T>(std::move(result));
    }
    const std::shared_ptr<MetricMapView> metrics_;
    std::mutex listeners_mutex_;
    ListenerSnapshot listeners_;
};
}
