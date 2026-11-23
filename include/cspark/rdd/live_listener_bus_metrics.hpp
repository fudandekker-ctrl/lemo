/*
 * C++ adaptation of Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
// scheduler/LiveListenerBus.scala:263-305.
#pragma once
#include "cspark/rdd/metrics_source.hpp"
#include "cspark/configuration/spark_conf.hpp"
namespace cspark::scheduler {
class LiveListenerBusMetrics : public metrics::source::Source {
private:
    const std::shared_ptr<SparkConf> conf_;
    const std::string source_name_ = "LiveListenerBus";
    const std::shared_ptr<metrics::MetricRegistry> registry_;
public:
    explicit LiveListenerBusMetrics(std::shared_ptr<SparkConf> conf);
    std::string source_name() const override { return source_name_; }
    std::shared_ptr<metrics::MetricRegistry> metric_registry() const override { return registry_; }
    const std::shared_ptr<metrics::Counter> num_events_posted;
    // Native Class.getName bridge; callers supply the dynamic listener class type_info.
    std::shared_ptr<metrics::Timer> get_timer_for_listener_class(const std::type_info &type);
protected:
    virtual void log_max_listener_classes(const std::string &class_name, int32_t maximum) const;
private:
    std::recursive_mutex timers_mutex_;
    std::unordered_map<std::string,std::shared_ptr<metrics::Timer>> per_listener_class_timers_;
};
}
