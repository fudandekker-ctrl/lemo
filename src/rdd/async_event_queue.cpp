/*
 * C++ adaptation of Apache Spark 4.0.1,
 * commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
 * Licensed under the Apache License, Version 2.0.
 * https://www.apache.org/licenses/LICENSE-2.0
 */
#include "cspark/rdd/async_event_queue.hpp"
#include "cspark/rdd/live_listener_bus.hpp"
#include "cspark/rdd/rdd_base.hpp"
#include "cspark/rdd/utils.hpp"
#include "cspark/configuration/config_helpers.hpp"
#include <chrono>
#include <condition_variable>
#include <deque>
#include <iostream>
#include <thread>
namespace cspark::scheduler {
namespace {
int64_t wall_time() {
    return std::chrono::duration_cast<std::chrono::milliseconds>(
        std::chrono::system_clock::now().time_since_epoch()).count();
}
int64_t difference(int64_t a, int64_t b) {
    const auto bits=static_cast<uint64_t>(a)-static_cast<uint64_t>(b);
    return bits<=uint64_t(INT64_MAX) ? int64_t(bits) : -1-int64_t(UINT64_MAX-bits);
}
const SparkListenerEvent::Ptr &poison_pill() {
    static const auto value=std::make_shared<const SparkListenerEvent>();
    static const SparkListenerEvent::Ptr event=value;
    return event;
}
}
// Native implementation of LinkedBlockingQueue's required bounded FIFO subset.
// Java's dual-lock implementation/interruptible waits are not duplicated.
struct AsyncEventQueue::EventQueue : metrics::Gauge<int32_t> {
    explicit EventQueue(int32_t capacity) : capacity(capacity) {}
    const int32_t capacity;
    mutable std::mutex mutex;
    std::condition_variable not_empty, not_full;
    std::deque<SparkListenerEvent::Ptr> events;
    bool offer(const SparkListenerEvent::Ptr &event) {
        { std::lock_guard<std::mutex> guard(mutex);
          if (events.size()==static_cast<size_t>(capacity)) return false;
          events.push_back(event); }
        not_empty.notify_one();return true;
    }
    void put(const SparkListenerEvent::Ptr &event) {
        if (util::ThreadInterruption::interrupted()) throw util::EventLoopInterrupted();
        { std::unique_lock<std::mutex> guard(mutex);
          not_full.wait(guard,[&] { return events.size()<static_cast<size_t>(capacity); });
          events.push_back(event); }
        not_empty.notify_one();
    }
    SparkListenerEvent::Ptr take() {
        if (util::ThreadInterruption::interrupted()) throw util::EventLoopInterrupted();
        SparkListenerEvent::Ptr event;
        { std::unique_lock<std::mutex> guard(mutex);
          not_empty.wait(guard,[&] { return !events.empty(); });
          event=std::move(events.front());events.pop_front(); }
        not_full.notify_one();return event;
    }
    std::optional<int32_t> get_value() const override {
        std::lock_guard<std::mutex> guard(mutex);return static_cast<int32_t>(events.size());
    }
};
AsyncEventQueue::AsyncEventQueue(std::string queue_name, std::shared_ptr<SparkConf> conf,
    std::shared_ptr<LiveListenerBusMetrics> metrics, std::shared_ptr<LiveListenerBus> bus)
    : name(std::move(queue_name)), conf_(std::move(conf)), metrics_(std::move(metrics)), bus_(bus),
      event_queue_([this] { if (!conf_ || !metrics_ || bus_.expired()) throw std::invalid_argument("null AsyncEventQueue dependency");
                            return std::make_shared<EventQueue>(capacity()); }()),
      dropped_events_(metrics_->metric_registry()->counter("queue."+name+".numDroppedEvents")),
      processing_time_(metrics_->metric_registry()->timer("queue."+name+".listenerProcessingTime")),
      dispatch_thread_([this] {
          auto registry=metrics_->metric_registry();
          registry->remove("queue."+name+".size");
          // Retain actual FIFO storage, never an owning outer-queue closure.
          registry->register_metric("queue."+name+".size",event_queue_);
          return "spark-listener-group-"+name;
      }(),[this] { run(); }) {}

int32_t AsyncEventQueue::capacity() const {
    const auto default_capacity=conf_->get(*internal::config::Package::get().listener_bus_event_queue_capacity);
    const auto key=std::string(internal::config::LISTENER_BUS_EVENT_QUEUE_PREFIX)+"."+name+".capacity";
    const auto value=conf_->get_option(key);
    const auto size=value ? internal::config::ConfigHelpers::to_int(*value,key) : default_capacity;
    if (size<=0) throw std::invalid_argument("capacity for event queue "+name+" must be greater than 0, but "+std::to_string(size)+" is configured.");
    return size;
}
void AsyncEventQueue::start(std::shared_ptr<SparkContext> context) {
    // Native ownership is a precondition, not a second lifecycle state machine.
    struct Lease { std::shared_ptr<AsyncEventQueue> queue;std::shared_ptr<LiveListenerBus> bus; };
    auto lease=std::make_shared<Lease>(Lease{shared_from_this(),bus_.lock()});
    if (!lease->bus) throw std::logic_error("AsyncEventQueue parent bus is no longer owned");
    if (started_.exchange(true)) throw std::logic_error(name+" already started!");
    context_=std::move(context);
    dispatch_thread_.start(std::move(lease));
}
void AsyncEventQueue::stop() {
    if (!started_.load()) throw std::logic_error("Attempted to stop "+name+" that has not yet started!");
    if (!stopped_.exchange(true)) {
        event_count_.inc();event_queue_->put(poison_pill());
    }
    if (!dispatch_thread_.is_current())
        dispatch_thread_.join(conf_->get(*internal::config::Package::get().listener_bus_exit_timeout));
}
void AsyncEventQueue::post(SparkListenerEvent::Ptr event) {
    if (stopped_.load()) return;
    event_count_.inc();
    if (!event) throw std::invalid_argument("null listener event");
    if (event_queue_->offer(event)) return;
    event_count_.dec();dropped_events_->inc();dropped_events_counter_.inc();
    if (!log_dropped_event_.exchange(true)) std::cerr<<"Dropping event from queue "<<name<<"; listener cannot keep up.\n";
    const auto count=dropped_events_counter_.get_count();
    const auto increased=difference(count,last_dropped_events_counter_.load());
    auto previous=last_report_timestamp_.load();const auto now=wall_time();
    if (increased>0 && difference(now,previous)>=60000 && last_report_timestamp_.compare_exchange_strong(previous,now)) {
        last_dropped_events_counter_.store(count);
        std::cerr<<"Dropped "<<increased<<" events from "<<name<<" since "<<previous<<"ms.\n";
    }
}
void AsyncEventQueue::dispatch() {
    LiveListenerBus::within_listener_thread().with_value(true,[&] {
        auto event=event_queue_->take();
        while (event!=poison_pill()) {
            auto timer=processing_time_->time();std::exception_ptr error;
            try { SparkListenerBus::post_to_all(event); } catch (...) { error=std::current_exception(); }
            timer->stop(); // Source finally: failure replaces pending, and count is NOT decremented.
            if (error) std::rethrow_exception(error);
            event_count_.dec();event=event_queue_->take();
        }
        event_count_.dec();
    });
}
void AsyncEventQueue::run() {
    util::Utils::try_or_stop_spark_context(context_,[this] { dispatch(); });
}
bool AsyncEventQueue::wait_until_empty(int64_t deadline_ms) const {
    while (event_count_.get_count()!=0) {
        if (wall_time()>deadline_ms) return false;
        if (util::ThreadInterruption::interrupted()) throw util::EventLoopInterrupted();
        std::this_thread::sleep_for(std::chrono::milliseconds(10));
    }
    return true;
}
std::shared_ptr<metrics::Timer> AsyncEventQueue::get_timer(const ListenerPtr &listener) {
    return metrics_->get_timer_for_listener_class(typeid(*listener));
}
void AsyncEventQueue::remove_listener_on_error(const ListenerPtr &listener) {
    auto bus=bus_.lock();
    if (!bus) throw std::logic_error("AsyncEventQueue parent bus is no longer owned");
    bus->remove_listener(listener);
}
}
