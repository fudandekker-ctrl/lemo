/*
 * C++ adaptation of Dropwizard Metrics 4.2.30,
 * commit b1eefab928c6e783320780ae457e3438285b1d91.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/metric_registry.hpp"
#include "cspark/rdd/exponentially_decaying_reservoir.hpp"
#include <unordered_set>
namespace cspark::metrics {
namespace {
class FunctionFilter final : public MetricFilter {
public:
    explicit FunctionFilter(std::function<bool(const std::string &)> test) : test_(std::move(test)) {}
    bool matches(const std::string &name, const std::shared_ptr<Metric> &) const override { return test_(name); }
private:
    const std::function<bool(const std::string &)> test_;
};
// Serializes only publication of built-in strong child->parent listener links.
// No metric notification, user equality, or object destruction occurs under this lock.
std::mutex registry_link_mutex;
}
std::shared_ptr<Metric> MetricMapView::get(const std::string &name) const {
    std::lock_guard<std::mutex> lock(mutex_);auto it = entries_.find(name);return it == entries_.end() ? nullptr : it->second;
}
MetricMapView::Entries MetricMapView::snapshot() const { std::lock_guard<std::mutex> lock(mutex_);return entries_; }
size_t MetricMapView::size() const { std::lock_guard<std::mutex> lock(mutex_);return entries_.size(); }
MetricFilter::Ptr MetricFilter::all() {
    static const auto value = std::make_shared<FunctionFilter>([](const std::string &) { return true; });return value;
}
MetricFilter::Ptr MetricFilter::starts_with(std::string prefix) {
    return std::make_shared<FunctionFilter>([prefix=std::move(prefix)](const std::string &name) { return name.compare(0,prefix.size(),prefix)==0; });
}
MetricFilter::Ptr MetricFilter::ends_with(std::string suffix) {
    return std::make_shared<FunctionFilter>([suffix=std::move(suffix)](const std::string &name) {
        return name.size()>=suffix.size() && name.compare(name.size()-suffix.size(),suffix.size(),suffix)==0;
    });
}
MetricFilter::Ptr MetricFilter::contains(std::string text) {
    return std::make_shared<FunctionFilter>([text=std::move(text)](const std::string &name) { return name.find(text)!=std::string::npos; });
}
MetricRegistry::MetricRegistry() : metrics_(std::make_shared<MetricMapView>()), listeners_(std::make_shared<const Listeners>()) {}
std::string MetricRegistry::name(const std::vector<std::optional<std::string>> &parts) {
    std::string result;
    for (const auto &part : parts) if (part && !part->empty()) { if (!result.empty()) result+='.';result+=*part; }
    return result;
}
std::string MetricRegistry::name(const std::type_info &type, const std::vector<std::optional<std::string>> &parts) {
    std::vector<std::optional<std::string>> all{type.name()};all.insert(all.end(),parts.begin(),parts.end());return name(all);
}
class MetricRegistry::ChildRegistryListener final : public MetricRegistryListenerBase {
public:
    ChildRegistryListener(std::shared_ptr<MetricRegistry> parent, std::string prefix)
        : parent_(std::move(parent)), prefix_(std::move(prefix)) {}
    const std::shared_ptr<MetricRegistry> &parent() const { return parent_; }
    void on_gauge_added(const std::string &key, const std::shared_ptr<GaugeMetric> &metric) override { parent_->register_metric(MetricRegistry::name({prefix_,key}),metric); }
    void on_gauge_removed(const std::string &key) override { parent_->remove(MetricRegistry::name({prefix_,key})); }
    void on_counter_added(const std::string &key, const std::shared_ptr<Counter> &metric) override { parent_->register_metric(MetricRegistry::name({prefix_,key}),metric); }
    void on_counter_removed(const std::string &key) override { parent_->remove(MetricRegistry::name({prefix_,key})); }
    void on_histogram_added(const std::string &key, const std::shared_ptr<Histogram> &metric) override { parent_->register_metric(MetricRegistry::name({prefix_,key}),metric); }
    void on_histogram_removed(const std::string &key) override { parent_->remove(MetricRegistry::name({prefix_,key})); }
    void on_meter_added(const std::string &key, const std::shared_ptr<Meter> &metric) override { parent_->register_metric(MetricRegistry::name({prefix_,key}),metric); }
    void on_meter_removed(const std::string &key) override { parent_->remove(MetricRegistry::name({prefix_,key})); }
    void on_timer_added(const std::string &key, const std::shared_ptr<Timer> &metric) override { parent_->register_metric(MetricRegistry::name({prefix_,key}),metric); }
    void on_timer_removed(const std::string &key) override { parent_->remove(MetricRegistry::name({prefix_,key})); }
private:
    const std::shared_ptr<MetricRegistry> parent_;
    const std::string prefix_;
};
bool MetricRegistry::reaches_registry(const MetricRegistry *target, std::vector<ListenerSnapshot> &keep_alive) const {
    std::vector<const MetricRegistry *> pending{this};std::unordered_set<const MetricRegistry *> visited;
    while (!pending.empty()) {
        const auto *current = pending.back();pending.pop_back();
        if (current==target) return true;
        if (!visited.insert(current).second) continue;
        auto snapshot = std::atomic_load(&current->listeners_);keep_alive.push_back(snapshot);
        for (const auto &listener : *snapshot) if (auto link=std::dynamic_pointer_cast<ChildRegistryListener>(listener))
            pending.push_back(link->parent().get());
    }
    return false;
}
void MetricRegistry::register_metric_impl(const std::string &key, const std::shared_ptr<Metric> &metric) {
    // Null is not IllegalArgumentException in the source: getOrAdd must not swallow it.
    if (!metric) throw std::logic_error("metric == null");
    if (auto child=std::dynamic_pointer_cast<MetricRegistry>(metric)) {
        auto self=weak_from_this().lock();
        if (!self) throw std::logic_error("Live child registry registration requires shared ownership");
        auto listener=std::make_shared<ChildRegistryListener>(std::move(self),key);
        std::vector<ListenerSnapshot> keep_alive;
        {
            std::lock_guard<std::mutex> graph_lock(registry_link_mutex);
            if (reaches_registry(child.get(),keep_alive)) throw std::logic_error("Cyclic live child registries are not supported");
            child->append_listener(listener);
        }
        child->replay_listener(listener); // Outside graph/map/listener locks, as source callbacks.
    } else if (auto set=std::dynamic_pointer_cast<MetricSet>(metric)) {
        register_all(*set,key);
    } else {
        bool inserted;
        { std::lock_guard<std::mutex> lock(metrics_->mutex_);inserted=metrics_->entries_.emplace(key,metric).second; }
        if (!inserted) throw std::invalid_argument("A metric named "+key+" already exists");
        on_metric_added(key,metric);
    }
}
void MetricRegistry::register_all(const MetricSet &set, std::optional<std::string> prefix) {
    auto view=set.get_metrics();
    if (!view) throw std::logic_error("MetricSet returned null map");
    for (const auto &entry : view->snapshot()) {
        const auto key=name({prefix,entry.first});
        if (auto nested=std::dynamic_pointer_cast<MetricSet>(entry.second)) register_all(*nested,key);
        else register_metric(key,entry.second);
    }
}
std::shared_ptr<Counter> MetricRegistry::counter(const std::string &key) { return counter(key,[] { return std::make_shared<Counter>(); }); }
std::shared_ptr<Counter> MetricRegistry::counter(const std::string &key, const std::function<std::shared_ptr<Counter>()> &supplier) { return get_or_add<Counter>(key,supplier); }
std::shared_ptr<Histogram> MetricRegistry::histogram(const std::string &key) { return histogram(key,[] { return std::make_shared<Histogram>(std::make_shared<ExponentiallyDecayingReservoir>()); }); }
std::shared_ptr<Histogram> MetricRegistry::histogram(const std::string &key, const std::function<std::shared_ptr<Histogram>()> &supplier) { return get_or_add<Histogram>(key,supplier); }
std::shared_ptr<Meter> MetricRegistry::meter(const std::string &key) { return meter(key,[] { return std::make_shared<Meter>(); }); }
std::shared_ptr<Meter> MetricRegistry::meter(const std::string &key, const std::function<std::shared_ptr<Meter>()> &supplier) { return get_or_add<Meter>(key,supplier); }
std::shared_ptr<Timer> MetricRegistry::timer(const std::string &key) { return timer(key,[] { return std::make_shared<Timer>(); }); }
std::shared_ptr<Timer> MetricRegistry::timer(const std::string &key, const std::function<std::shared_ptr<Timer>()> &supplier) { return get_or_add<Timer>(key,supplier); }
std::shared_ptr<GaugeMetric> MetricRegistry::gauge(const std::string &key) { return gauge(key,[] { return std::make_shared<DefaultSettableGauge<std::any>>(); }); }
std::shared_ptr<GaugeMetric> MetricRegistry::gauge(const std::string &key, const std::function<std::shared_ptr<GaugeMetric>()> &supplier) { return get_or_add<GaugeMetric>(key,supplier); }
bool MetricRegistry::remove(const std::string &key) {
    std::shared_ptr<Metric> metric;
    {
        std::lock_guard<std::mutex> lock(metrics_->mutex_);auto it=metrics_->entries_.find(key);
        if (it==metrics_->entries_.end()) return false;
        metric=it->second;metrics_->entries_.erase(it);
    }
    on_metric_removed(key,metric);return true;
}
void MetricRegistry::remove_matching(const MetricFilter &filter) {
    for (const auto &entry : metrics_->snapshot()) if (filter.matches(entry.first,entry.second)) remove(entry.first);
}
void MetricRegistry::append_listener(const ListenerPtr &listener) {
    if (!listener) throw std::logic_error("null MetricRegistryListener");
    std::lock_guard<std::mutex> lock(listeners_mutex_);
    auto next=std::make_shared<Listeners>(*std::atomic_load(&listeners_));next->push_back(listener);
    std::atomic_store(&listeners_,ListenerSnapshot(std::move(next)));
}
void MetricRegistry::replay_listener(const ListenerPtr &listener) {
    for (const auto &entry : metrics_->snapshot()) notify_added(listener,entry.first,entry.second);
}
void MetricRegistry::add_listener(ListenerPtr listener) { append_listener(listener);replay_listener(listener); }
void MetricRegistry::remove_listener(const ListenerPtr &listener) {
    if (!listener) return;
    for (;;) {
        const auto snapshot=std::atomic_load(&listeners_);size_t index=0;
        while (index<snapshot->size() && !listener->equals(*(*snapshot)[index])) ++index;
        if (index==snapshot->size()) return;
        std::lock_guard<std::mutex> lock(listeners_mutex_);
        if (std::atomic_load(&listeners_)!=snapshot) continue;
        auto next=std::make_shared<Listeners>(*snapshot);next->erase(next->begin()+index);
        std::atomic_store(&listeners_,ListenerSnapshot(std::move(next)));return;
    }
}
void MetricRegistry::on_metric_added(const std::string &key, const std::shared_ptr<Metric> &metric) {
    const auto snapshot=std::atomic_load(&listeners_);for (const auto &listener : *snapshot) notify_added(listener,key,metric);
}
void MetricRegistry::on_metric_removed(const std::string &key, const std::shared_ptr<Metric> &metric) {
    const auto snapshot=std::atomic_load(&listeners_);for (const auto &listener : *snapshot) notify_removed(listener,key,metric);
}
void MetricRegistry::notify_added(const ListenerPtr &listener,const std::string &key,const std::shared_ptr<Metric> &metric) {
    if (auto value=std::dynamic_pointer_cast<GaugeMetric>(metric)) listener->on_gauge_added(key,value);
    else if (auto value=std::dynamic_pointer_cast<Counter>(metric)) listener->on_counter_added(key,value);
    else if (auto value=std::dynamic_pointer_cast<Histogram>(metric)) listener->on_histogram_added(key,value);
    else if (auto value=std::dynamic_pointer_cast<Meter>(metric)) listener->on_meter_added(key,value);
    else if (auto value=std::dynamic_pointer_cast<Timer>(metric)) listener->on_timer_added(key,value);
    else throw std::invalid_argument("Unknown metric type");
}
void MetricRegistry::notify_removed(const ListenerPtr &listener,const std::string &key,const std::shared_ptr<Metric> &metric) {
    if (auto value=std::dynamic_pointer_cast<GaugeMetric>(metric)) listener->on_gauge_removed(key);
    else if (auto value=std::dynamic_pointer_cast<Counter>(metric)) listener->on_counter_removed(key);
    else if (auto value=std::dynamic_pointer_cast<Histogram>(metric)) listener->on_histogram_removed(key);
    else if (auto value=std::dynamic_pointer_cast<Meter>(metric)) listener->on_meter_removed(key);
    else if (auto value=std::dynamic_pointer_cast<Timer>(metric)) listener->on_timer_removed(key);
    else throw std::invalid_argument("Unknown metric type");
}
void MetricRegistry::require_sortable_name(const std::string &key) {
    for (unsigned char ch : key) if (ch>=0x80) throw std::logic_error("Native non-ASCII metric-name sorting is not connected");
}
MetricNameSnapshot MetricRegistry::get_names() const {
    std::set<std::string> names;
    for (const auto &entry : metrics_->snapshot()) { require_sortable_name(entry.first);names.insert(entry.first); }
    return MetricNameSnapshot(std::move(names));
}
}
