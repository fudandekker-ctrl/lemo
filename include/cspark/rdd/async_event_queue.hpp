/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/spark_listener_bus.hpp"
#include "cspark/rdd/live_listener_bus_metrics.hpp"
#include "cspark/rdd/native_daemon_thread.hpp"
#include <atomic>
namespace cspark { class SparkContext; }
namespace cspark::scheduler {
class LiveListenerBus;
class AsyncEventQueue : public SparkListenerBus, public std::enable_shared_from_this<AsyncEventQueue> {
    struct EventQueue;
public:
    AsyncEventQueue(std::string name, std::shared_ptr<SparkConf>,
                    std::shared_ptr<LiveListenerBusMetrics>, std::shared_ptr<LiveListenerBus>);
    const std::string name;
    int32_t capacity() const;
    void start(std::shared_ptr<SparkContext>);
    void stop();
    void post(SparkListenerEvent::Ptr);
    bool wait_until_empty(int64_t deadline_ms) const;
    void remove_listener_on_error(const ListenerPtr &) override;
    // Native termination observation, distinct from source timed stop().
    bool await_termination(int64_t timeout_ms = 0) { return dispatch_thread_.join(timeout_ms); }
    std::exception_ptr uncaught_error() const { return dispatch_thread_.uncaught_error(); }
protected:
    std::shared_ptr<metrics::Timer> get_timer(const ListenerPtr &) override;
private:
    void dispatch();
    void run();
    const std::shared_ptr<SparkConf> conf_;
    const std::shared_ptr<LiveListenerBusMetrics> metrics_;
    // Worker's execution lease promotes this to a strong owner. The backlink
    // itself must not create bus->queue->bus cycles after source queue removal.
    const std::weak_ptr<LiveListenerBus> bus_;
    const std::shared_ptr<EventQueue> event_queue_;
    metrics::Counter event_count_, dropped_events_counter_;
    std::atomic<int64_t> last_dropped_events_counter_{0}, last_report_timestamp_{0};
    std::atomic<bool> log_dropped_event_{false}, started_{false}, stopped_{false};
    std::shared_ptr<SparkContext> context_;
    const std::shared_ptr<metrics::Counter> dropped_events_;
    const std::shared_ptr<metrics::Timer> processing_time_;
    util::NativeDaemonThread dispatch_thread_;
};
}
