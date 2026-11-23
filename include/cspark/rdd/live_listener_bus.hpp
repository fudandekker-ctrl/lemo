/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#pragma once
#include "cspark/rdd/spark_listener.hpp"
#include "cspark/rdd/dynamic_variable.hpp"
#include "cspark/rdd/live_listener_bus_metrics.hpp"
#include "cspark/rdd/metrics_system.hpp"
#include "cspark/rdd/timeout_exception.hpp"
#include <atomic>
#include <mutex>
#include <set>
#include <type_traits>
#include <typeinfo>
namespace cspark { class SparkContext; }
namespace cspark::scheduler {
class AsyncEventQueue;
class LiveListenerBus : public std::enable_shared_from_this<LiveListenerBus> {
public:
    explicit LiveListenerBus(std::shared_ptr<SparkConf>);
    virtual ~LiveListenerBus() = default;
    LiveListenerBus(const LiveListenerBus &) = delete;
    LiveListenerBus &operator=(const LiveListenerBus &) = delete;
    static util::DynamicVariable<bool> &within_listener_thread();
    inline static constexpr const char *SHARED_QUEUE = "shared";
    inline static constexpr const char *APP_STATUS_QUEUE = "appStatus";
    inline static constexpr const char *EXECUTOR_MANAGEMENT_QUEUE = "executorManagement";
    inline static constexpr const char *EVENT_LOG_QUEUE = "eventLog";
    void add_to_shared_queue(std::shared_ptr<SparkListenerInterface> listener) { add_to_queue(std::move(listener),SHARED_QUEUE); }
    void add_to_management_queue(std::shared_ptr<SparkListenerInterface> listener) { add_to_queue(std::move(listener),EXECUTOR_MANAGEMENT_QUEUE); }
    void add_to_status_queue(std::shared_ptr<SparkListenerInterface> listener) { add_to_queue(std::move(listener),APP_STATUS_QUEUE); }
    void add_to_event_log_queue(std::shared_ptr<SparkListenerInterface> listener) { add_to_queue(std::move(listener),EVENT_LOG_QUEUE); }
    void add_to_queue(std::shared_ptr<SparkListenerInterface>, const std::string &name);
    virtual void remove_listener(const std::shared_ptr<SparkListenerInterface> &);
    virtual void post(SparkListenerEvent::Ptr);
    void start(std::shared_ptr<SparkContext>, std::shared_ptr<metrics::MetricsSystem>);
    void stop();
    void wait_until_empty(int64_t timeout_ms = 10000) const;
    std::shared_ptr<LiveListenerBusMetrics> metrics() const { return metrics_; }
    // Source testing views. Buffer access is copied under the original monitor.
    std::optional<std::vector<SparkListenerEvent::Ptr>> queued_events() const;
    std::vector<std::shared_ptr<SparkListenerInterface>> listeners() const;
    std::set<std::string> active_queues() const;
    std::optional<int32_t> get_queue_capacity(const std::string &) const;
    template<class T> std::vector<std::shared_ptr<T>> find_listeners_by_class() const {
        static_assert(std::is_base_of_v<SparkListenerInterface,T>);
        std::vector<std::shared_ptr<T>> result;
        for (const auto &listener:listeners()) {
            const auto *raw=listener.get();
            if (typeid(*raw)==typeid(T)) result.push_back(std::static_pointer_cast<T>(listener));
        }
        return result;
    }
private:
    using Queues = std::vector<std::shared_ptr<AsyncEventQueue>>;
    using Events = std::vector<SparkListenerEvent::Ptr>;
    void post_to_queues(const SparkListenerEvent::Ptr &);
    void add_queue(const std::shared_ptr<AsyncEventQueue> &);
    void remove_queue(const std::shared_ptr<AsyncEventQueue> &);
    void clear_queues();
    const std::shared_ptr<SparkConf> conf_;
    const std::shared_ptr<LiveListenerBusMetrics> metrics_;
    mutable std::recursive_mutex monitor_;
    std::mutex queues_mutex_;
    std::shared_ptr<const Queues> queues_;
    std::shared_ptr<Events> queued_events_;
    std::shared_ptr<SparkContext> context_;
    std::atomic<bool> started_{false},stopped_{false};
};
}
