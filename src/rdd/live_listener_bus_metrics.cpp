/*
 * C++ adaptation of Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "lemo/rdd/live_listener_bus_metrics.hpp"
#include "lemo/configuration/internal_config.hpp"
#include <iostream>
namespace lemo::scheduler {
namespace {
std::shared_ptr<SparkConf> require_conf(std::shared_ptr<SparkConf> conf) {
    if (!conf) throw std::invalid_argument("null LiveListenerBusMetrics SparkConf");
    return conf;
}
}
LiveListenerBusMetrics::LiveListenerBusMetrics(std::shared_ptr<SparkConf> conf)
    : conf_(require_conf(std::move(conf))), registry_(std::make_shared<metrics::MetricRegistry>()),
      num_events_posted(registry_->counter(metrics::MetricRegistry::name(
          std::vector<std::optional<std::string>>{"numEventsPosted"}))) {}
std::shared_ptr<metrics::Timer> LiveListenerBusMetrics::get_timer_for_listener_class(const std::type_info &type) {
    std::lock_guard<std::recursive_mutex> lock(timers_mutex_);
    const std::string class_name=type.name();
    const auto maximum=conf_->get(*internal::config::Package::get().listener_bus_metrics_max_listener_classes_timed);
    auto found=per_listener_class_timers_.find(class_name);
    if (found!=per_listener_class_timers_.end()) return found->second;
    if (static_cast<int64_t>(per_listener_class_timers_.size())==maximum) {
        if (maximum!=0) log_max_listener_classes(class_name,maximum);
        return {};
    }
    auto timer=registry_->timer(metrics::MetricRegistry::name({"listenerProcessingTime",class_name}));
    per_listener_class_timers_[class_name]=timer;
    return per_listener_class_timers_.at(class_name);
}
void LiveListenerBusMetrics::log_max_listener_classes(const std::string &class_name,int32_t maximum) const {
    std::cerr << "Not measuring processing time for listener class " << class_name
              << " because a maximum of " << maximum << " listener classes are already timed.\n";
}
}
