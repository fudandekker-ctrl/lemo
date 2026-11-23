/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/live_listener_bus.hpp"
#include "cspark/rdd/async_event_queue.hpp"
#include <algorithm>
#include <chrono>
namespace cspark::scheduler {
LiveListenerBus::LiveListenerBus(std::shared_ptr<SparkConf> conf)
    : conf_(std::move(conf)), metrics_(std::make_shared<LiveListenerBusMetrics>(conf_)),
      queues_(std::make_shared<const Queues>()), queued_events_(std::make_shared<Events>()) {}
util::DynamicVariable<bool> &LiveListenerBus::within_listener_thread() {
    static util::DynamicVariable<bool> value(false);return value;
}
void LiveListenerBus::add_to_queue(std::shared_ptr<SparkListenerInterface> listener,const std::string &name) {
    const auto self=shared_from_this();
    std::lock_guard<std::recursive_mutex> lock(monitor_);
    if (stopped_.load()) throw std::logic_error("LiveListenerBus is stopped.");
    const auto snapshot=std::atomic_load(&queues_);
    for (const auto &queue:*snapshot) if (queue->name==name) { queue->add_listener(std::move(listener));return; }
    auto queue=std::make_shared<AsyncEventQueue>(name,conf_,metrics_,self);
    queue->add_listener(std::move(listener));
    if (started_.load()) queue->start(context_);
    add_queue(queue); // The source starts a newly created queue before publication.
}
void LiveListenerBus::remove_listener(const std::shared_ptr<SparkListenerInterface> &listener) {
    const auto self=shared_from_this();
    std::lock_guard<std::recursive_mutex> lock(monitor_);
    const auto snapshot=std::atomic_load(&queues_);
    Queues empty;
    // Source filter is eager: remove from ALL queues before stopping any empty queue.
    for (const auto &queue:*snapshot) {
        queue->remove_listener(listener);
        if (queue->listeners().empty()) empty.push_back(queue);
    }
    for (const auto &queue:empty) {
        if (started_.load() && !stopped_.load()) queue->stop();
        remove_queue(queue);
    }
}
void LiveListenerBus::post(SparkListenerEvent::Ptr event) {
    const auto self=shared_from_this();
    if (stopped_.load()) return;
    metrics_->num_events_posted->inc();
    if (!std::atomic_load(&queued_events_)) { post_to_queues(event);return; }
    {
        std::lock_guard<std::recursive_mutex> lock(monitor_);
        if (!started_.load()) { std::atomic_load(&queued_events_)->push_back(std::move(event));return; }
    }
    post_to_queues(event);
}
void LiveListenerBus::post_to_queues(const SparkListenerEvent::Ptr &event) {
    const auto snapshot=std::atomic_load(&queues_);
    for (const auto &queue:*snapshot) queue->post(event);
}
void LiveListenerBus::start(std::shared_ptr<SparkContext> context,std::shared_ptr<metrics::MetricsSystem> system) {
    const auto self=shared_from_this();
    std::lock_guard<std::recursive_mutex> lock(monitor_);
    if (started_.exchange(true)) throw std::logic_error("LiveListenerBus already started.");
    context_=std::move(context);
    const auto snapshot=std::atomic_load(&queues_);
    for (const auto &queue:*snapshot) {
        queue->start(context_);
        const auto buffered=std::atomic_load(&queued_events_);
        for (const auto &event:*buffered) queue->post(event);
    }
    std::shared_ptr<Events> previous=std::atomic_exchange(&queued_events_,std::shared_ptr<Events>{});
    if (!system) throw std::invalid_argument("null MetricsSystem");
    system->register_source(metrics_);
    // Retain old native event refs through registration, outside the atomic op.
}
void LiveListenerBus::stop() {
    const auto self=shared_from_this();
    if (!started_.load()) throw std::logic_error("Attempted to stop bus that has not yet started!");
    if (stopped_.exchange(true)) return;
    // SPARK-30285: never hold the bus monitor while joining dispatch threads.
    const auto snapshot=std::atomic_load(&queues_);
    for (const auto &queue:*snapshot) queue->stop();
    clear_queues();
}
void LiveListenerBus::wait_until_empty(int64_t timeout_ms) const {
    const auto self=shared_from_this();
    const auto now=std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
    const auto bits=static_cast<uint64_t>(now)+static_cast<uint64_t>(timeout_ms);
    const int64_t deadline=bits<=uint64_t(INT64_MAX) ? int64_t(bits) : -1-int64_t(UINT64_MAX-bits);
    const auto snapshot=std::atomic_load(&queues_);
    for (const auto &queue:*snapshot) if (!queue->wait_until_empty(deadline))
        throw util::TimeoutException("The event queue is not empty after "+std::to_string(timeout_ms)+" ms.");
}
std::optional<std::vector<SparkListenerEvent::Ptr>> LiveListenerBus::queued_events() const {
    const auto self=shared_from_this();
    std::lock_guard<std::recursive_mutex> lock(monitor_);
    const auto snapshot=std::atomic_load(&queued_events_);
    if (!snapshot) return {};return *snapshot;
}
std::vector<std::shared_ptr<SparkListenerInterface>> LiveListenerBus::listeners() const {
    const auto self=shared_from_this();
    const auto snapshot=std::atomic_load(&queues_);
    std::vector<std::shared_ptr<SparkListenerInterface>> result;
    for (const auto &queue:*snapshot) {
        auto listeners=queue->listeners();result.insert(result.end(),listeners.begin(),listeners.end());
    }
    return result;
}
std::set<std::string> LiveListenerBus::active_queues() const {
    const auto self=shared_from_this();
    const auto snapshot=std::atomic_load(&queues_);std::set<std::string> result;
    for (const auto &queue:*snapshot) result.insert(queue->name);return result;
}
std::optional<int32_t> LiveListenerBus::get_queue_capacity(const std::string &name) const {
    const auto self=shared_from_this();
    const auto snapshot=std::atomic_load(&queues_);
    for (const auto &queue:*snapshot) if (queue->name==name) return queue->capacity();return {};
}
void LiveListenerBus::add_queue(const std::shared_ptr<AsyncEventQueue> &queue) {
    std::shared_ptr<const Queues> previous;
    {
        std::lock_guard<std::mutex> lock(queues_mutex_);
        auto next=std::make_shared<Queues>(*std::atomic_load(&queues_));next->push_back(queue);
        previous=std::atomic_exchange(&queues_,std::shared_ptr<const Queues>(std::move(next)));
    }
}
void LiveListenerBus::remove_queue(const std::shared_ptr<AsyncEventQueue> &queue) {
    std::shared_ptr<const Queues> previous;
    {
        std::lock_guard<std::mutex> lock(queues_mutex_);
        auto next=std::make_shared<Queues>(*std::atomic_load(&queues_));
        auto found=std::find(next->begin(),next->end(),queue);if (found==next->end()) return;
        next->erase(found);
        previous=std::atomic_exchange(&queues_,std::shared_ptr<const Queues>(std::move(next)));
    }
}
void LiveListenerBus::clear_queues() {
    auto next=std::make_shared<const Queues>();std::shared_ptr<const Queues> previous;
    {
        std::lock_guard<std::mutex> lock(queues_mutex_);previous=std::atomic_exchange(&queues_,std::move(next));
    }
}
}
