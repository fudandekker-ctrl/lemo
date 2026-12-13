#include "gtest_runner.hpp"
#include "lemo/rdd/live_listener_bus_metrics.hpp"
#include "lemo/rdd/spark_listener_bus.hpp"
#include "lemo/configuration/internal_config.hpp"
#include <atomic>
#include <iostream>
#include <thread>
#include <vector>
namespace {
namespace m=lemo::metrics;
namespace s=lemo::scheduler;
const std::string key="spark.scheduler.listenerbus.metrics.maxListenerClassesTimed";
void check(bool value,const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &text) {
    try { action(); } catch (const std::exception &e) { if (std::string(e.what()).find(text)!=std::string::npos) return;throw; }
    throw std::runtime_error("expected metrics failure: "+text);
}
class First final : public s::SparkListener {};
class Second final : public s::SparkListener {};
class Third final : public s::SparkListener {};
class Metrics final : public s::LiveListenerBusMetrics {
public:
    using LiveListenerBusMetrics::LiveListenerBusMetrics;
    mutable int errors=0;
protected:
    void log_max_listener_classes(const std::string &,int32_t) const override { ++errors; }
};
void source_and_limits() {
    auto conf=std::make_shared<lemo::SparkConf>(false);auto metrics=std::make_shared<Metrics>(conf);
    std::shared_ptr<m::source::Source> source=metrics;
    auto registry=source->metric_registry();
    check(source->source_name()=="LiveListenerBus" && registry==metrics->metric_registry() &&
        registry->counter("numEventsPosted")==metrics->num_events_posted && metrics->num_events_posted->get_count()==0,
        "Source exposes one original registry and original posted counter");
    metrics->num_events_posted->inc();check(registry->counter("numEventsPosted")->get_count()==1,"posted counter is actual state, not a delivered-event counter");
    check(conf->get(*lemo::internal::config::Package::get().listener_bus_metrics_max_listener_classes_timed)==128,
        "original typed class-timer default is consumed");
    conf->set(key,"1");auto first=metrics->get_timer_for_listener_class(typeid(First));
    check(first && first==metrics->get_timer_for_listener_class(typeid(First)) &&
        first==registry->timer(m::MetricRegistry::name({"listenerProcessingTime",typeid(First).name()})),
        "timer cache and actual registry retain original class timer");
    check(!metrics->get_timer_for_listener_class(typeid(Second)) && metrics->errors==1,"exact configured class count refuses a new class and logs");
    conf->set(key,"-2");rejects([&] { metrics->get_timer_for_listener_class(typeid(First)); },"larger than -1");
    conf->set(key,"bad");rejects([&] { metrics->get_timer_for_listener_class(typeid(First)); },"should be int");
    conf->set(key,"0");check(metrics->get_timer_for_listener_class(typeid(First))==first,"existing timer is reused after reading current valid zero config");
    check(metrics->get_timer_for_listener_class(typeid(Second)) && metrics->errors==1,
        "source size==max, not >=max: dynamically lowering maximum below existing count does not introduce a new guard");
    registry->remove(m::MetricRegistry::name({"listenerProcessingTime",typeid(First).name()}));
    check(metrics->get_timer_for_listener_class(typeid(First))==first && registry->get_timers().size()==1,
        "class cache keeps its source object after independent manual registry removal, without implicit reregistration");
    auto disabled_conf=std::make_shared<lemo::SparkConf>(false);disabled_conf->set(key,"0");Metrics disabled(disabled_conf);
    check(!disabled.get_timer_for_listener_class(typeid(First)) && !disabled.get_timer_for_listener_class(typeid(Second)) &&
        disabled.errors==0 && disabled.metric_registry()->get_timers().size()==0,"SPARK-39973 disabled timers do not log errors or create placeholders");
    disabled_conf->set(key,"-1");
    check(disabled.get_timer_for_listener_class(typeid(First)) && disabled.get_timer_for_listener_class(typeid(Second)) &&
        disabled.get_timer_for_listener_class(typeid(Third)),"minus one preserves unlimited source branch");
}
class CountingListener final : public s::SparkListener {
public:
    int calls=0;
    void on_other_event(const s::SparkListenerEvent &) override { ++calls; }
};
class CustomEvent final : public s::SparkListenerEvent {};
class TimedSparkBus final : public s::SparkListenerBus {
public:
    explicit TimedSparkBus(std::shared_ptr<Metrics> metrics) : metrics_(std::move(metrics)) {}
protected:
    std::shared_ptr<m::Timer> get_timer(const ListenerPtr &listener) override {
        return metrics_->get_timer_for_listener_class(typeid(*listener));
    }
private:
    const std::shared_ptr<Metrics> metrics_;
};
void actual_listener_consumer() {
    auto metrics=std::make_shared<Metrics>(std::make_shared<lemo::SparkConf>(false));TimedSparkBus bus(metrics);
    auto first=std::make_shared<CountingListener>(),second=std::make_shared<CountingListener>();
    bus.add_listener(first);bus.add_listener(second);bus.post_to_all(std::make_shared<CustomEvent>());
    auto timer=metrics->get_timer_for_listener_class(typeid(CountingListener));
    check(first->calls==1 && second->calls==1 && timer->get_count()==2 && metrics->metric_registry()->get_timers().size()==1,
        "actual SparkListenerBus callback delivery consumes one original per-class Timer for both instances");
    check(metrics->num_events_posted->get_count()==0,"synchronous dispatch fixture does not impersonate LiveListenerBus posted-event producer");
}
class TimerListener final : public m::MetricRegistryListenerBase {
public:
    std::function<void(const std::string &,const std::shared_ptr<m::Timer> &)> added;
    void on_timer_added(const std::string &name,const std::shared_ptr<m::Timer> &timer) override { if (added) added(name,timer); }
};
void failure_reentry_and_concurrency() {
    auto conf=std::make_shared<lemo::SparkConf>(false);conf->set(key,"1");Metrics metrics(conf);
    const auto first_key=m::MetricRegistry::name({"listenerProcessingTime",typeid(First).name()});
    metrics.metric_registry()->counter(first_key);
    rejects([&] { metrics.get_timer_for_listener_class(typeid(First)); },"different type");
    metrics.metric_registry()->remove(first_key);
    auto listener=std::make_shared<TimerListener>();std::shared_ptr<m::Timer> nested;
    listener->added=[&](const std::string &name,const std::shared_ptr<m::Timer> &) {
        if (name==first_key) nested=metrics.get_timer_for_listener_class(typeid(Second));
    };
    metrics.metric_registry()->add_listener(listener);
    auto first=metrics.get_timer_for_listener_class(typeid(First));
    check(first && nested && metrics.metric_registry()->get_timers().size()==2,
        "source synchronized permits reentry and does not repeat class-limit check after registry callbacks");
    metrics.metric_registry()->remove_listener(listener);listener->added={};
    auto concurrent_conf=std::make_shared<lemo::SparkConf>(false);Metrics concurrent(concurrent_conf);
    std::vector<std::shared_ptr<m::Timer>> results(16);std::vector<std::thread> threads;
    for (size_t i=0;i<results.size();++i) threads.emplace_back([&,i] { results[i]=concurrent.get_timer_for_listener_class(typeid(First)); });
    for (auto &thread:threads) thread.join();
    for (const auto &timer:results) check(timer==results.front(),"concurrent callers share one class timer identity");
    check(concurrent.metric_registry()->get_timers().size()==1,"one real registered timer for one concurrent class");
}
class TimedBus final : public s::SparkListenerBus {
public:
    explicit TimedBus(std::shared_ptr<s::LiveListenerBusMetrics> metrics) : metrics_(std::move(metrics)) {}
protected:
    std::shared_ptr<m::Timer> get_timer(const ListenerPtr &listener) override {
        return metrics_->get_timer_for_listener_class(typeid(*listener));
    }
private:
    const std::shared_ptr<s::LiveListenerBusMetrics> metrics_;
};
class Event final : public s::SparkListenerEvent {};
void real_source_and_dispatch() {
    auto conf=std::make_shared<lemo::SparkConf>(false);auto metrics=std::make_shared<Metrics>(conf);
    auto root=std::make_shared<m::MetricRegistry>();
    std::shared_ptr<m::source::Source> source=metrics;root->register_metric(source->source_name(),source->metric_registry());
    TimedBus bus(metrics);bus.add_listener(std::make_shared<First>());bus.add_listener(std::make_shared<First>());
    bus.add_listener(std::make_shared<Second>());bus.post_to_all(std::make_shared<Event>());
    const auto first_key=m::MetricRegistry::name({"listenerProcessingTime",typeid(First).name()});
    auto first=metrics->metric_registry()->get_timers().get(first_key);
    check(first && first->get_count()==2 && first->get_snapshot()->size()==2 &&
        root->get_timers().get("LiveListenerBus."+first_key)==first,
        "Source registry live mirroring and actual SparkListenerBus share the same real Timer across same-class listeners");
    check(metrics->get_timer_for_listener_class(typeid(Second))->get_count()==1 && metrics->num_events_posted->get_count()==0,
        "direct synchronous dispatch records durations but does not pretend a LiveListenerBus.post occurred");
    auto queue_size=std::make_shared<m::DefaultSettableGauge<int32_t>>(3);
    metrics->metric_registry()->register_gauge("queue.shared.size",queue_size);
    auto mirrored=std::dynamic_pointer_cast<m::Gauge<int32_t>>(root->get_gauges().get("LiveListenerBus.queue.shared.size"));
    check(mirrored==queue_size && mirrored->get_value()==3,"registry Gauge erasure preserves actual typed object and value");
    metrics->metric_registry()->remove("queue.shared.size");
    check(!root->get_gauges().get("LiveListenerBus.queue.shared.size"),"live Source removal is mirrored by key");
}
}

TEST(LiveListenerMetrics, SourceAndLimits) {
    source_and_limits();
}

TEST(LiveListenerMetrics, ActualListenerConsumer) {
    actual_listener_consumer();
}

TEST(LiveListenerMetrics, FailureReentryAndConcurrency) {
    failure_reentry_and_concurrency();
}

TEST(LiveListenerMetrics, RealSourceAndDispatch) {
    real_source_and_dispatch();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
