#include "gtest_runner.hpp"
// Fixed Spark 4.0.1 SQLMetrics.scala; SQLMetricsSuite.scala SPARK-28332,
// SPARK-34399 and SPARK-34567.
#include "lemo/execution/metric/sql_metrics.hpp"
#include "lemo/rdd/rdd_base.hpp"
#include "lemo/rdd/live_listener_bus.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/rdd/shuffle_services.hpp"
#include "lemo/configuration/spark_conf.hpp"
#include <algorithm>
#include <limits>
namespace {
using namespace lemo;
namespace m=execution::metric;
void check(bool condition,const char *message) { if (!condition) throw std::runtime_error(message); }
template<class F> void fails(F action) {
    try { action(); } catch (const std::exception &) { return; }
    throw std::runtime_error("expected SQL metric refusal");
}
class Context final : public SparkContext {
public:
    Context() : bus(std::make_shared<scheduler::LiveListenerBus>(std::make_shared<SparkConf>(false))) {}
    int32_t new_rdd_id() override { throw std::logic_error("not a data fixture"); }
    std::shared_ptr<ContextCleaner> cleaner() const override { return {}; }
    std::shared_ptr<scheduler::LiveListenerBus> listener_bus() const override { return bus; }
    std::shared_ptr<LocalProperties> get_local_properties() const override { return properties; }
    void set_local_properties(std::shared_ptr<LocalProperties> value) override { properties=std::move(value); }
    const std::shared_ptr<scheduler::LiveListenerBus> bus;
    mutable std::shared_ptr<LocalProperties> properties=std::make_shared<LocalProperties>();
};
class Task final : public TaskContextImpl {
public:
    explicit Task(std::shared_ptr<executor::TaskMetrics> metrics, int64_t attempt = 0)
        : TaskContextImpl(1,0,0,attempt,0,1,{},std::make_shared<LocalProperties>(),{},std::move(metrics),1) {}
    std::vector<std::shared_ptr<metrics::source::Source>> get_metrics_sources(const std::string &) const override {
        throw std::logic_error("no metrics system in fixture");
    }
};
void accumulator_contracts(Context &context) {
    auto size=m::SQLMetrics::create_size_metric(context,"bytes");
    check(size->is_zero() && size->value()==0 && size->is_registered() && !size->count_failed_values(),"invalid size is registered but reports zero");
    util::AccumulatorV2Node::Ptr erased=size;
    auto info=erased->to_info_update();
    check(std::any_cast<int64_t>(*info.update)==-1 && info.internal && info.count_failed_values && info.metadata=="sql",
        "polymorphic SQL observation retains raw invalid value and SQL metadata");
    auto observed=erased->to_info(std::any(int64_t(7)),std::any(int64_t(9)));
    check(std::any_cast<int64_t>(*observed.update)==7 && std::any_cast<int64_t>(*observed.value)==9 && observed.metadata=="sql",
        "SQL toInfo retains caller observations");
    size->add(-8);check(size->is_zero(),"negative update is ignored");
    size->set(-4);check(size->is_zero(),"negative assignment is ignored");
    size->add(0);check(!size->is_zero() && size->value()==0,"valid zero differs from invalid initial minus one");
    auto invalid=std::make_shared<m::SQLMetric>("size",-1);
    size->merge(*invalid);check(size->value()==0 && !size->is_zero(),"merging invalid metric cannot subtract one");
    invalid->add(5);size->merge(*invalid);check(size->value()==5,"merge starts at valid zero");
    auto copy=size->copy();check(copy->value()==5 && !copy->metadata(),"copy retains value without original registration");
    size->reset();check(size->is_zero() && size->value()==0 && copy->value()==5,"reset restores original sentinel independently");
    m::SQLMetric zero("sum");check(zero.is_zero(),"sum default zero is source isZero");
    zero.add(3);zero.add(4);check(zero.value()==7,"sum source increments");
    zero.reset();check(zero.value()==0 && zero.is_zero(),"sum reset");
    m::SQLMetric wrapping("sum");wrapping.add(std::numeric_limits<int64_t>::max());wrapping.add(1);
    check(wrapping.value()==std::numeric_limits<int64_t>::min(),"JVM Long addition wraps without C++ signed overflow");
    auto sent=std::dynamic_pointer_cast<m::SQLMetric>(invalid->copy_and_reset());
    check(sent && sent->is_zero() && sent->value()==0 && !sent->metadata(),"copyAndReset restores sentinel without copying metadata");
}
void factories_and_driver(Context &context) {
    m::SQLMetricMap metrics{
        {"count", m::SQLMetrics::create_metric(context, "count")},
        {"bytes", m::SQLMetrics::create_size_metric(context, "bytes")},
        {"elapsed", m::SQLMetrics::create_timing_metric(context, "elapsed")}};
    for (const auto &entry:metrics)
        check(util::AccumulatorContext::get(entry.second->id())==entry.second,"factories share original accumulator registration");
    auto lease=m::SQLMetricMapLease::acquire(metrics);
    auto stored=catalyst::qualify_native(lease);
    metrics.at("count")->add(3);
    check(stored.get().get().at("count")==metrics.at("count") && stored.get().get().at("count")->value()==3,"sealed map retains exact accumulator identity");
    auto payload=std::make_shared<int>(42);std::weak_ptr<int> payload_weak=payload;
    auto native=metrics.at("count");
    auto foreign=std::shared_ptr<m::SQLMetric>(native.get(),[native,payload](m::SQLMetric *) {});
    auto safe=m::SQLMetricMapLease::acquire({{"wrapped",foreign}});
    payload.reset();foreign.reset();
    check(payload_weak.expired() && safe.get().at("wrapped")==native,
        "lease strips caller deleter captures while retaining canonical metric identity");
    fails([&] { (void)m::SQLMetricMapLease::acquire({{"unsealed",std::make_shared<m::SQLMetric>("sum")}}); });
    auto average=m::SQLMetrics::create_average_metric(context,"average");average->set(1.29);
    check(average->value()==12,"average stores source decimal scaling and truncation");
    average->set(std::numeric_limits<double>::infinity());check(average->value()==std::numeric_limits<int64_t>::max(),"JVM double to long saturation");
    fails([&] { metrics.at("count")->set(1.5); });
    auto nano=m::SQLMetrics::create_nano_timing_metric(context,"ns");check(nano->metric_type()=="nsTiming" && nano->is_zero(),"source nano factory");
    m::SQLMetrics::post_driver_metric_updates(context,std::nullopt,metrics);
    check(context.bus->queued_events()->empty(),"missing execution ID posts no driver observation");
    m::SQLMetrics::post_driver_metric_updates(context,std::string("17"),metrics);
    auto queued=*context.bus->queued_events();
    auto event=std::dynamic_pointer_cast<const execution::ui::SparkListenerDriverAccumUpdates>(queued.back());
    check(event && event->execution_id==17 && event->accum_updates.size()==metrics.size(),"driver updates go to original bus as typed source event");
    metrics.at("count")->add(2);
    const auto count_id=metrics.at("count")->id();
    check(std::count_if(event->accum_updates.begin(),event->accum_updates.end(),
        [&](const auto &item) { return item.first==count_id && item.second==3; })==1 &&
        std::count_if(event->accum_updates.begin(),event->accum_updates.end(),
        [&](const auto &item) { return item.first==count_id; })==1,
        "event contains exactly one original count metric with its captured value, not a mutable metric alias");
    for (const auto &id:{std::string(""),std::string(" 1"),std::string("1x"),std::string("9223372036854775808")})
        fails([&] { m::SQLMetrics::post_driver_metric_updates(context,id,metrics); });
    fails([&] { (void)m::SQLMetricMapLease::acquire({{"bad",{}}}); });
    fails([&] { m::SQLMetric wrong("size",1); });
    util::LongAccumulator other;fails([&] { average->merge(other); });
}
}

static int run_contract() {
    try {
        Context context;
        auto original = m::SQLMetrics::create_size_metric(context, "copy test");
        original->add(4);
        const auto task_copy = [&](int64_t attempt, int64_t value) {
            auto copy = std::dynamic_pointer_cast<m::SQLMetric>(original->write_replace());
            TaskContextScope scope(std::make_shared<Task>(executor::TaskMetrics::empty(), attempt));
            copy->read_object();
            check(copy->is_zero() && copy->id() == original->id(), "task copies reset and retain the driver ID");
            copy->add(value);
            return copy;
        };
        auto first = task_copy(701, 9);
        auto second = task_copy(702, 13);
        check(first->value() == 9 && second->value() == 13 && original->value() == 4 &&
            util::AccumulatorContext::get(original->id()) == original, "tasks keep independent metric values");
        original->merge(*first);
        check(original->value() == 13, "only the selected task update reaches the driver");
        accumulator_contracts(context);factories_and_driver(context);
        return 0;
    } catch (const std::exception &error) { ADD_FAILURE() <<error.what()<<'\n';return 1; }
    return 0;
}

TEST(SqlMetrics, SqlMetricMetadataAndRegistration) {
    const int status = run_contract();
    if (!HasFailure()) {
        EXPECT_EQ(status, 0);
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
