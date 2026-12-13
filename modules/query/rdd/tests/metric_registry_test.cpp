#include "gtest_runner.hpp"
#include "lemo/rdd/metric_registry.hpp"
#include "lemo/rdd/exponentially_decaying_reservoir.hpp"
#include <atomic>
#include <functional>
#include <iostream>
#include <stdexcept>
#include <thread>
#include <type_traits>
#include <vector>

namespace {
namespace m = lemo::metrics;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F action, const std::string &text) {
    try { action(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(text) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected registry failure: " + text);
}
class FixedGauge final : public m::Gauge<int> {
public:
    std::optional<int> get_value() const override { return 17; }
};
class RecordedListener : public m::MetricRegistryListenerBase {
public:
    std::vector<std::string> events;
    std::vector<std::shared_ptr<m::Metric>> added;
    std::function<void(const std::string &)> on_counter, on_remove;
    void on_gauge_added(const std::string &key,const std::shared_ptr<m::GaugeMetric> &value) override { record("g+",key,value); }
    void on_gauge_removed(const std::string &key) override { events.push_back("g-"+key); }
    void on_counter_added(const std::string &key,const std::shared_ptr<m::Counter> &value) override {
        record("c+",key,value);if (on_counter) on_counter(key);
    }
    void on_counter_removed(const std::string &key) override { events.push_back("c-"+key);if (on_remove) on_remove(key); }
    void on_histogram_added(const std::string &key,const std::shared_ptr<m::Histogram> &value) override { record("h+",key,value); }
    void on_histogram_removed(const std::string &key) override { events.push_back("h-"+key); }
    void on_meter_added(const std::string &key,const std::shared_ptr<m::Meter> &value) override { record("m+",key,value); }
    void on_meter_removed(const std::string &key) override { events.push_back("m-"+key); }
    void on_timer_added(const std::string &key,const std::shared_ptr<m::Timer> &value) override { record("t+",key,value); }
    void on_timer_removed(const std::string &key) override { events.push_back("t-"+key); }
private:
    void record(const std::string &kind,const std::string &key,std::shared_ptr<m::Metric> value) {
        events.push_back(kind+key);added.push_back(std::move(value));
    }
};
class EqualListener final : public RecordedListener {
public:
    explicit EqualListener(int id) : id_(id) {}
    bool equals(const m::MetricRegistryListener &other) const override {
        auto value=dynamic_cast<const EqualListener *>(&other);return value && value->id_==id_;
    }
private:
    const int id_;
};
class AtomicListener final : public m::MetricRegistryListenerBase {
public:
    std::atomic<int> added{0};
    void on_counter_added(const std::string &,const std::shared_ptr<m::Counter> &) override { ++added; }
};
class EntriesSet final : public m::MetricSet {
public:
    explicit EntriesSet(m::MetricMapView::Entries entries) : values_(std::make_shared<m::MetricMapView>(std::move(entries))) {}
    std::shared_ptr<const m::MetricMapView> get_metrics() const override { return values_; }
private:
    const std::shared_ptr<m::MetricMapView> values_;
};
class FunctionFilter final : public m::MetricFilter {
public:
    explicit FunctionFilter(std::function<bool(const std::string &,const std::shared_ptr<m::Metric> &)> test) : test_(std::move(test)) {}
    bool matches(const std::string &key,const std::shared_ptr<m::Metric> &metric) const override { return test_(key,metric); }
private:
    const std::function<bool(const std::string &,const std::shared_ptr<m::Metric> &)> test_;
};
class UnknownMetric final : public m::Metric {};

// MetricRegistryTest:35-216,278-353: five kinds, original object identity and notifications.
void registration_and_views() {
    m::MetricRegistry registry;auto listener=std::make_shared<RecordedListener>();registry.add_listener(listener);
    auto gauge=std::make_shared<FixedGauge>();auto counter=std::make_shared<m::Counter>();
    auto histogram=std::make_shared<m::Histogram>(std::make_shared<m::ExponentiallyDecayingReservoir>());
    auto meter=std::make_shared<m::Meter>();auto timer=std::make_shared<m::Timer>();
    check(registry.register_gauge("g",gauge)==gauge && registry.register_metric("c",counter)==counter &&
        registry.register_metric("h",histogram)==histogram && registry.register_metric("m",meter)==meter &&
        registry.register_metric("t",timer)==timer,"registration returns original metric objects");
    check(listener->events==std::vector<std::string>{"g+g","c+c","h+h","m+m","t+t"} &&
        listener->added==std::vector<std::shared_ptr<m::Metric>>{gauge,counter,histogram,meter,timer},"five source notification kinds preserve original references");
    rejects([&] { registry.register_metric("c",counter); },"already exists");
    check(listener->events.size()==5,"duplicate registration does not notify again");
    check(registry.get_gauges().get("g")==gauge && registry.get_counters().get("c")==counter &&
        registry.get_histograms().get("h")==histogram && registry.get_meters().get("m")==meter &&
        registry.get_timers().get("t")==timer,"typed getters retain original objects");
    auto names=registry.get_names();check(names.values()==std::set<std::string>{"c","g","h","m","t"},"source names are sorted snapshot");
    auto counters=registry.get_counters();auto view=registry.get_metrics();
    static_assert(std::is_same_v<decltype(view),std::shared_ptr<const m::MetricMapView>>);
    registry.counter("later");check(view->get("later") && !counters.get("later") && !names.values().count("later"),
        "getMetrics remains live while sorted names and typed getters are snapshots");
    auto copied=view->snapshot();copied.clear();check(view->size()==6,"modifying owned view snapshot cannot mutate registry storage");
    auto replay=std::make_shared<RecordedListener>();registry.add_listener(replay);
    check(replay->added.size()==6,"new listener catches up all existing metrics");
    registry.remove_listener(replay);registry.counter("after-remove");check(replay->added.size()==6,"removed listener receives no later notification");
    for (const auto &key:{"g","c","h","m","t"}) check(registry.remove(key),"existing metric removal succeeds");
    check(!registry.remove("missing") && view->get("c")==nullptr,"remove commits facts before returning");
    check(std::vector<std::string>(listener->events.end()-5,listener->events.end())==
        std::vector<std::string>{"g-g","c-c","h-h","m-m","t-t"},"five removal notification kinds");

    auto owner=std::make_shared<m::MetricRegistry>();std::weak_ptr<m::MetricRegistry> weak=owner;
    auto owned=owner->counter("owned");std::weak_ptr<m::Counter> weak_metric=owned;owned.reset();
    auto retained=owner->get_metrics();owner.reset();
    check(weak.expired() && retained->get("owned") && !weak_metric.expired(),"live view retains actual map storage without retaining Registry object");
    retained.reset();check(weak_metric.expired(),"last view releases its original stored metrics");
}

// Source getOrAdd:515-529: supplier and notification are both inside IllegalArgumentException catch.
void factories_and_failures() {
    m::MetricRegistry registry;int creations=0;
    auto counter=registry.counter("c",[&] { ++creations;return std::make_shared<m::Counter>(); });
    check(counter==registry.counter("c",[&]() -> std::shared_ptr<m::Counter> { ++creations;throw std::runtime_error("must not create"); }) && creations==1,
        "existing kind is reused without invoking supplier");
    check(registry.histogram("h")==registry.histogram("h") && registry.meter("m")==registry.meter("m") && registry.timer("t")==registry.timer("t"),
        "default factories retain one Histogram/Meter/Timer per key");
    auto custom_hist=std::make_shared<m::Histogram>(std::make_shared<m::ExponentiallyDecayingReservoir>());
    auto custom_meter=std::make_shared<m::Meter>();auto custom_timer=std::make_shared<m::Timer>();
    check(registry.histogram("custom-h",[&] { return custom_hist; })==custom_hist &&
        registry.meter("custom-m",[&] { return custom_meter; })==custom_meter &&
        registry.timer("custom-t",[&] { return custom_timer; })==custom_timer,"custom factories preserve supplied identity");
    rejects([&] { registry.timer("c"); },"different type");
    rejects([&] { registry.counter("supplier-invalid",[]() -> std::shared_ptr<m::Counter> { throw std::invalid_argument("supplier invalid"); }); },"different type");
    rejects([&] { registry.counter("supplier-logic",[]() -> std::shared_ptr<m::Counter> { throw std::logic_error("supplier logic"); }); },"supplier logic");
    check(!registry.get_metrics()->get("supplier-logic"),"non-IllegalArgument supplier exception does not create a metric");
    auto supplier_winner=std::make_shared<m::Counter>();
    check(registry.counter("supplier-published",[&]() -> std::shared_ptr<m::Counter> {
        registry.register_metric("supplier-published",supplier_winner);throw std::invalid_argument("supplier after publish");
    })==supplier_winner,"IllegalArgument from supplier itself is absorbed when it already published the expected kind");
    rejects([&] { registry.counter("wrong-kind-race",[&] {
        registry.timer("wrong-kind-race");return std::make_shared<m::Counter>();
    }); },"different type");
    check(registry.get_timers().get("wrong-kind-race")!=nullptr,"factory losing to another kind retains the winning metric");
    for (bool supplier:{false,true}) {
        bool failed=false;
        try {
            if (supplier) registry.counter("null-supplier",[] { return std::shared_ptr<m::Counter>{}; });
            else registry.register_metric("null",std::shared_ptr<m::Metric>{});
        } catch (const std::invalid_argument &) { throw std::runtime_error("null metric must not be absorbed as an IllegalArgument failure"); }
        catch (const std::logic_error &error) { failed=std::string(error.what())=="metric == null"; }
        check(failed,"null metric propagates its independent failure identity");
    }
    check(!registry.get_metrics()->get("null") && !registry.get_metrics()->get("null-supplier"),"null registration publishes no metric");
    rejects([&] { registry.counter("supplier-logic",[&]() -> std::shared_ptr<m::Counter> {
        registry.counter("supplier-logic");throw std::logic_error("supplier logic failure");
    }); },"supplier logic failure");
    check(registry.get_metrics()->get("supplier-logic")!=nullptr,"non-IllegalArgumentException propagates without undoing supplier publication");

    m::MetricRegistry notifying;auto failing=std::make_shared<RecordedListener>();notifying.add_listener(failing);
    failing->on_counter=[&](const std::string &key) {
        check(notifying.get_metrics()->get(key)!=nullptr,"map publication precedes added callback");
        throw std::invalid_argument("notification invalid");
    };
    auto value=notifying.counter("absorbed");
    check(value && notifying.get_metrics()->get("absorbed")==value,"typed getOrAdd absorbs notification IllegalArgumentException through same-kind recheck");
    auto direct=std::make_shared<m::Counter>();rejects([&] { notifying.register_metric("direct",direct); },"notification invalid");
    check(notifying.get_metrics()->get("direct")==direct,"direct register propagates callback failure without rollback");
    failing->on_counter=[](const std::string &) { throw std::logic_error("notification logic failure"); };
    rejects([&] { notifying.counter("logic"); },"notification logic failure");
    check(notifying.get_metrics()->get("logic")!=nullptr,"other callback exceptions escape typed getOrAdd after publication");
    failing->on_remove=[&](const std::string &key) {
        check(!notifying.get_metrics()->get(key),"deletion precedes removed callback");throw std::runtime_error("remove notification failed");
    };
    rejects([&] { notifying.remove("logic"); },"remove notification failed");
    check(!notifying.get_metrics()->get("logic"),"remove callback failure does not restore removed metric");

    m::MetricRegistry interrupted_notifications;auto broken=std::make_shared<RecordedListener>(),late=std::make_shared<RecordedListener>();
    broken->on_counter=[](const std::string &) { throw std::invalid_argument("notification invalid"); };
    interrupted_notifications.add_listener(broken);interrupted_notifications.add_listener(late);
    auto survived=interrupted_notifications.counter("created");
    check(survived && broken->events.size()==1 && late->events.empty() && interrupted_notifications.counter("created")==survived,
        "getOrAdd absorbs a notified IllegalArgument after publication without resuming later listeners or retrying notifications");
    m::MetricRegistry unknown;unknown.register_metric("opaque",std::make_shared<UnknownMetric>());
    auto catching=std::make_shared<RecordedListener>();rejects([&] { unknown.add_listener(catching); },"Unknown metric type");
    unknown.counter("valid");check(catching->events==std::vector<std::string>{"c+valid"},"listener remains registered when initial replay rejects unknown metric");
    rejects([&] { unknown.remove("opaque"); },"Unknown metric type");
    check(!unknown.get_metrics()->get("opaque"),"unknown metric removal commits before dispatch-type rejection");
}

void concurrent_factory_identity() {
    m::MetricRegistry registry;auto listener=std::make_shared<AtomicListener>();registry.add_listener(listener);
    std::atomic<int> ready{0};std::atomic<bool> release{false};std::vector<std::shared_ptr<m::Counter>> results(8);
    std::vector<std::thread> threads;
    for (size_t i=0;i<results.size();++i) threads.emplace_back([&,i] {
        results[i]=registry.counter("shared",[&] {
            auto value=std::make_shared<m::Counter>();++ready;
            while (!release.load()) std::this_thread::yield();return value;
        });
    });
    while (ready.load()!=int(results.size())) std::this_thread::yield();release.store(true);
    for (auto &thread:threads) thread.join();
    for (const auto &value:results) check(value==results.front(),"racing factories return the winner's original object");
    check(listener->added==1 && registry.get_metrics()->size()==1,"concurrent first factories publish and notify exactly one metric");
}

void listener_snapshots_and_equality() {
    m::MetricRegistry duplicate;auto repeated=std::make_shared<RecordedListener>();duplicate.add_listener(repeated);duplicate.add_listener(repeated);
    duplicate.counter("one");check(repeated->events.size()==2,"source listener list accepts duplicate registrations");
    duplicate.remove_listener(repeated);duplicate.counter("two");check(repeated->events.size()==3,"remove deletes only one duplicate registration");
    m::MetricRegistry equality;auto earlier=std::make_shared<EqualListener>(7),target=std::make_shared<EqualListener>(7);
    equality.add_listener(earlier);equality.add_listener(target);equality.remove_listener(std::make_shared<EqualListener>(7));equality.counter("one");
    check(earlier->events.empty() && target->events.size()==1,"registry listener remove is first equals match without ListenerBus identity precondition");
    m::MetricRegistry changing;auto first=std::make_shared<RecordedListener>(),second=std::make_shared<RecordedListener>(),added=std::make_shared<RecordedListener>();
    first->on_counter=[&](const std::string &key) { if (key=="one") { changing.remove_listener(second);changing.add_listener(added); } };
    changing.add_listener(first);changing.add_listener(second);changing.counter("one");
    check(first->events.size()==1 && second->events.size()==1 && added->events.size()==1,
        "COW notification retains removed listener while new listener receives current metric via explicit replay");
    changing.counter("two");check(second->events.size()==1 && added->events.size()==2,"later notifications use changed COW snapshot");
}

void filters_and_names() {
    m::MetricRegistry registry;auto c=registry.counter("b");registry.counter("a");registry.timer("timer");
    std::vector<std::string> visited;
    auto filter=std::make_shared<FunctionFilter>([&](const std::string &key,const std::shared_ptr<m::Metric> &value) {
        check(std::dynamic_pointer_cast<m::Counter>(value)!=nullptr,"typed getter tests kind before invoking filter");visited.push_back(key);return key=="b";
    });
    check(registry.get_counters(filter).get("b")==c && visited.size()==2,"typed filter receives original objects of only matching kind");
    check(m::MetricFilter::starts_with("tim")->matches("timer",{}) && m::MetricFilter::ends_with("er")->matches("timer",{}) &&
        m::MetricFilter::contains("im")->matches("timer",{}) && m::MetricFilter::all()->matches("anything",{}),"source built-in filter forms");
    auto replacing=std::make_shared<FunctionFilter>([&](const std::string &key,const std::shared_ptr<m::Metric> &) {
        if (key!="b") return false;registry.remove("b");registry.counter("b");return true;
    });
    registry.remove_matching(*replacing);check(!registry.get_metrics()->get("b"),"removeMatching removes by key even when filter replaced its old value");
    check(m::MetricRegistry::name({"one",std::nullopt,"","three"})=="one.three" &&
        m::MetricRegistry::name({std::nullopt,""}).empty(),"dotted names elide null and empty components");
    check(m::MetricRegistry::name(typeid(FixedGauge),{"x"})==std::string(typeid(FixedGauge).name())+".x","class names use native dynamic class-name bridge");
    auto non_ascii=registry.counter("计数");check(registry.counter("计数")==non_ascii,"non-ASCII registry identity lookup does not silently change key");
    rejects([&] { registry.get_names(); },"non-ASCII");rejects([&] { registry.get_counters(); },"non-ASCII");
}

// MetricRegistryTest:357-412,480-617 distinguish static sets from live child registries.
void metric_sets_and_children() {
    auto value=std::make_shared<m::Counter>();auto inner=std::make_shared<EntriesSet>(m::MetricMapView::Entries{{"c",value}});
    EntriesSet outer({{"inner",inner}});m::MetricRegistry flattened;flattened.register_all(outer,"prefix");
    check(flattened.get_counters().get("prefix.inner.c")==value && !flattened.get_metrics()->get("prefix"),"registerAll recursively flattens static sets without registering set nodes");
    auto parent=std::make_shared<m::MetricRegistry>(),child=std::make_shared<m::MetricRegistry>(),deep=std::make_shared<m::MetricRegistry>();
    auto initial=child->counter("initial");check(parent->register_metric("child",child)==child && !parent->get_metrics()->get("child"),
        "live child registration returns original child but publishes no child registry node");
    check(parent->get_counters().get("child.initial")==initial,"live child registration catches up existing original metrics");
    child->register_metric("deep",deep);auto timed=deep->timer("clock");
    check(parent->get_timers().get("child.deep.clock")==timed && child->get_timers().get("deep.clock")==timed,"deep child additions preserve original metric across mirrors");
    deep->remove("clock");child->remove("initial");check(parent->get_metrics()->size()==0,"deep and direct child removals propagate through original subscriptions");
    child->counter("existing");m::MetricRegistry snapshot;snapshot.register_all(*child,"static");child->counter("later");
    check(snapshot.get_metrics()->get("static.existing") && !snapshot.get_metrics()->get("static.later") && parent->get_metrics()->get("child.later"),
        "registerAll Registry is static expansion while register child remains live");
    auto shared=std::make_shared<m::MetricRegistry>(),other=std::make_shared<m::MetricRegistry>();
    parent->register_metric("shared",shared);other->register_metric("also",shared);auto joined=shared->counter("x");
    check(parent->get_counters().get("shared.x")==joined && other->get_counters().get("also.x")==joined,"valid shared-child DAG retains both live mirror parents");

    auto conflict_parent=std::make_shared<m::MetricRegistry>(),conflict_child=std::make_shared<m::MetricRegistry>();
    auto old=conflict_parent->counter("p.c");conflict_child->counter("c");
    rejects([&] { conflict_parent->register_metric("p",conflict_child); },"already exists");
    auto after=conflict_child->counter("after");
    check(conflict_parent->get_counters().get("p.c")==old && conflict_parent->get_counters().get("p.after")==after,
        "failed child replay keeps its installed listener and prior parent facts");
    m::MetricRegistry unowned;auto detached=std::make_shared<m::MetricRegistry>();
    rejects([&] { unowned.register_metric("x",detached); },"shared ownership");detached->counter("later");
    check(unowned.get_metrics()->size()==0,"unowned native live-child registration rejects before subscription publication");

    auto a=std::make_shared<m::MetricRegistry>(),b=std::make_shared<m::MetricRegistry>();
    rejects([&] { a->register_metric("self",a); },"Cyclic");
    a->register_metric("b",b);rejects([&] { b->register_metric("a",a); },"Cyclic");
    auto survivor=b->counter("survivor");
    check(a->get_counters().get("b.survivor")==survivor && b->get_metrics()->size()==1 && a->get_metrics()->size()==1,
        "native direct/indirect cycle rejection leaves existing valid link without a partial extra subscription");

    auto retained_parent=std::make_shared<m::MetricRegistry>(),retained_child=std::make_shared<m::MetricRegistry>();
    std::weak_ptr<m::MetricRegistry> weak_parent=retained_parent;retained_parent->register_metric("c",retained_child);
    auto view=retained_parent->get_metrics();retained_parent.reset();
    check(!weak_parent.expired(),"child listener strongly retains source parent registry");
    auto retained_counter=retained_child->counter("later");check(view->get("c.later")==retained_counter,"retained parent remains functional through live child callback");
    retained_child.reset();check(weak_parent.expired(),"last child releases built-in parent strong edge without a cycle");

    auto callbacks=std::make_shared<RecordedListener>();auto extra_parent=std::make_shared<m::MetricRegistry>(),extra_child=std::make_shared<m::MetricRegistry>();
    callbacks->on_counter=[&](const std::string &) { extra_parent->register_metric("nested",extra_child); };
    auto callback_parent=std::make_shared<m::MetricRegistry>(),callback_child=std::make_shared<m::MetricRegistry>();
    callback_parent->add_listener(callbacks);callback_child->counter("before");callback_parent->register_metric("child",callback_child);
    extra_child->counter("ok");check(extra_parent->get_metrics()->get("nested.ok")!=nullptr,"child replay user notification runs outside native graph publication lock");
}

struct ReentrantValue {
    explicit ReentrantValue(std::function<void()> action={}) : action(std::move(action)) {}
    ~ReentrantValue() { if (action) action(); }
    std::function<void()> action;
};
void gauge_contracts() {
    m::DefaultSettableGauge<std::string> initialized(std::string("default"));
    check(initialized.get_value()==std::string("default"),"source constructor default value is retained");
    initialized.set_value(std::string("updated"));check(initialized.get_value()==std::string("updated"),"setValue overwrites existing default");
    initialized.set_value(std::nullopt);check(!initialized.get_value(),"setValue can restore source null");
    auto gauge=std::make_shared<m::DefaultSettableGauge<std::string>>();check(!gauge->get_value(),"source settable gauge defaults to null");
    gauge->set_value("first");check(gauge->get_value()=="first","settable gauge stores explicit original value");
    gauge->set_value("second");check(gauge->get_value()=="second","setValue overwrites prior value");
    gauge->set_value({});check(!gauge->get_value(),"setValue may restore null");
    m::MetricRegistry registry;auto plain=std::make_shared<FixedGauge>();registry.gauge("plain",[&] { return plain; });int calls=0;
    check(registry.gauge("plain",[&]() -> std::shared_ptr<m::GaugeMetric> { ++calls;return std::make_shared<m::DefaultSettableGauge<int>>(9); })==plain && calls==0,
        "erased Gauge kind reuses plain Gauge without invoking a SettableGauge supplier");
    auto defaulted=registry.gauge("default");auto settable=std::dynamic_pointer_cast<m::DefaultSettableGauge<std::any>>(defaulted);
    check(settable && !settable->get_value() && registry.gauge("default")==defaulted,"default Gauge factory creates and reuses nullable SettableGauge");
    auto holder=std::make_shared<m::DefaultSettableGauge<std::shared_ptr<ReentrantValue>>>();bool destroyed=false,saw_null=false;
    auto replacement=std::make_shared<ReentrantValue>();auto original=std::make_shared<ReentrantValue>([&] {
        destroyed=true;saw_null=!holder->get_value();holder->set_value(replacement);
    });
    holder->set_value(original);original.reset();holder->set_value({});
    check(destroyed && saw_null && holder->get_value()==replacement,"native last-value destruction reenters gauge after publication without atomic internal lock");
}
}

TEST(MetricRegistry, RegistrationAndViews) {
    registration_and_views();
}

TEST(MetricRegistry, FactoriesAndFailures) {
    factories_and_failures();
}

TEST(MetricRegistry, ConcurrentFactoryIdentity) {
    concurrent_factory_identity();
}

TEST(MetricRegistry, ListenerSnapshotsAndEquality) {
    listener_snapshots_and_equality();
}

TEST(MetricRegistry, FiltersAndNames) {
    filters_and_names();
}

TEST(MetricRegistry, MetricSetsAndChildren) {
    metric_sets_and_children();
}

TEST(MetricRegistry, GaugeContracts) {
    gauge_contracts();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
