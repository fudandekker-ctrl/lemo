#include "gtest_runner.hpp"
// Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// MetricsSystem.scala / MetricsConfig.scala and their suites; TaskContextImpl.scala:293.
#include "lemo/rdd/metrics_system.hpp"
#include "lemo/rdd/task_context.hpp"
#include "lemo/rdd/task_metrics.hpp"
#include "lemo/configuration/internal_config.hpp"
#include <iostream>
#include <functional>
#include <future>
#include <type_traits>

namespace {
namespace m = lemo::metrics;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class Error, class F> void rejects(F f) {
    try { f(); } catch (const Error &) { return; }
    throw std::runtime_error("expected metrics operation to reject");
}
struct Source : m::source::Source {
    const std::string name;
    std::shared_ptr<m::MetricRegistry> registry = std::make_shared<m::MetricRegistry>();
    bool fail_registry = false;
    explicit Source(std::string name) : name(std::move(name)) {}
    std::string source_name() const override { return name; }
    std::shared_ptr<m::MetricRegistry> metric_registry() const override {
        if (fail_registry) throw std::runtime_error("registry getter failed");
        return registry;
    }
};
struct System : m::MetricsSystem {
    using MetricsSystem::MetricsSystem;
    mutable int conflicts = 0, warnings = 0;
    auto registry() const { return registry_; }
    void log_registry_conflict(std::exception_ptr) const override { ++conflicts; }
    void log_default_name(const std::string &, const std::string &) const override { ++warnings; }
};
std::shared_ptr<lemo::SparkConf> conf() { return std::make_shared<lemo::SparkConf>(false); }
void naming() {
    auto source = std::make_shared<Source>("dummySource");
    auto settings = conf();
    settings->set("spark.app.id", "testId").set("spark.executor.id", "driver");
    System driver("driver", settings);
    check(driver.build_registry_name(source) == "testId.driver.dummySource", "source driver naming");
    System worker("worker", settings);
    check(worker.build_registry_name(source) == "dummySource", "non driver/executor does not prefix app identity");
    settings->set("spark.executor.id", "1").set("spark.app.name", "testName")
        .set("spark.metrics.namespace", "${spark.app.name}");
    System executor("executor", settings);
    check(executor.build_registry_name(source) == "testName.1.dummySource", "typed namespace substitution");
    settings->set("spark.metrics.namespace", "${spark.doesnotexist}");
    check(executor.build_registry_name(source) == "${spark.doesnotexist}.1.dummySource", "unresolved namespace remains literal");
    settings->set("spark.metrics.namespace", "");
    check(executor.build_registry_name(source) == "1.dummySource", "Some empty namespace does not fall back to app ID");
    auto missing = conf();
    System absent("driver", missing);
    check(absent.build_registry_name(source) == "dummySource" && absent.warnings == 2, "both missing identities use default and warn independently");
    missing->set("spark.executor.id", "driver");
    check(absent.build_registry_name(source) == "dummySource" && absent.warnings == 3, "missing app alone uses default");
    auto app_only = conf(); app_only->set("spark.app.id", "testId");
    System no_executor("executor", app_only);
    check(no_executor.build_registry_name(source) == "dummySource" && no_executor.warnings == 1, "missing executor alone uses default");
}
void configuration() {
    auto settings = conf();
    settings->set("spark.metrics.conf.*.sink.console.period", "10")
        .set("spark.metrics.conf.*.sink.console.unit", "seconds")
        .set("spark.metrics.conf.*.source.jvm.class", "org.apache.spark.metrics.source.JvmSource")
        .set("spark.metrics.conf.master.sink.console.period", "20")
        .set("spark.metrics.conf.master.sink.console.unit", "minutes");
    m::MetricsConfig config(settings);
    rejects<std::logic_error>([&] { config.get_instance("master"); });
    config.initialize();
    auto master = config.get_instance("master");
    auto worker = config.get_instance("worker");
    check(master->snapshot().size() == 5 && master->get_property("sink.console.period") == "20" &&
        master->get_property("sink.console.unit") == "minutes" &&
        master->get_property("source.jvm.class") == "org.apache.spark.metrics.source.JvmSource" &&
        master->get_property("sink.servlet.path") == "/metrics/master/json" &&
        master->get_property("sink.servlet.class") == "org.apache.spark.metrics.sink.MetricsServlet",
        "pinned MetricsConfigSuite master oracle");
    check(worker->snapshot().size() == 5 && worker->get_property("sink.console.period") == "10" &&
        worker->get_property("sink.console.unit") == "seconds" &&
        worker->get_property("sink.servlet.path") == "/metrics/json", "wildcard defaults used by unknown worker");
    check(config.get_instance("worker") == worker && config.get_instance("another") == worker &&
        config.get_instance("master") == master, "source actual per-instance/default Properties references");
    auto sub = config.sub_properties(master, std::regex("^sink\\.(.+)\\.(.+)"));
    check(sub.size() == 2 && sub.at("console")->get_property("period") == "20" &&
        sub.at("servlet")->get_property("path") == "/metrics/master/json", "original subProperties split");
    auto raw = std::make_shared<lemo::LocalProperties>();
    raw->set_property("bad-key.x", "ignored");raw->set_property("a.b.c", "kept");
    auto split = config.sub_properties(raw, std::regex("^([a-zA-Z]+)\\.(.+)"));
    check(split.size() == 1 && split.at("a")->get_property("b.c") == "kept", "unmatched instance prefixes ignored");
    settings->set("spark.metrics.conf", "not-parsed.properties");
    rejects<m::UnsupportedMetricsPath>([&] { m::MetricsSystem system("driver", settings); });
    const auto &package = lemo::internal::config::Package::get();
    for (const auto &entry : {package.executor_id, package.metrics_namespace, package.metrics_conf})
        check(lemo::internal::config::ConfigEntryNode::find_entry(entry->key) == entry && entry->is_public,
            "typed source config declarations retain registered identity and visibility");
}
void registration_and_removal() {
    System system("worker", conf());
    auto first = std::make_shared<Source>("foo");
    auto second = std::make_shared<Source>("foo");
    auto neighbor = std::make_shared<Source>("foobar");
    auto first_counter = first->registry->counter("count");first_counter->inc(3);
    second->registry->counter("count")->inc(9);
    neighbor->registry->counter("count");
    system.register_source(first);system.register_source(second);system.register_source(first);
    system.register_source(neighbor);
    auto matches = system.get_sources_by_name("foo");
    check(matches == m::MetricsSystem::Sources({first, second, first}) && system.conflicts == 2 &&
        system.get_sources_by_name("fo").empty(), "source list retains ordered duplicates even on registry collision");
    check(system.registry()->get_counters().get("foo.count") == first_counter && first_counter->get_count() == 3,
        "registry collision does not replace the original metric");
    auto late = first->registry->counter("late");
    check(system.registry()->get_counters().get("foo.late") == late, "real child registry remains live");
    system.remove_source(first);
    check(system.get_sources_by_name("foo") == m::MetricsSystem::Sources({second, first}) &&
        system.get_sources_by_name("foobar") == m::MetricsSystem::Sources({neighbor}) &&
        !system.registry()->get_counters().get("foo.count") && !system.registry()->get_counters().get("foobar.count"),
        "source removes first equal reference and original raw prefix clears neighbor metrics too");
    check(matches.size() == 3 && matches.front() == first, "returned query snapshot survives later mutation");
    auto failing = std::make_shared<Source>("failing");failing->fail_registry = true;
    rejects<std::runtime_error>([&] { system.register_source(failing); });
    check(system.get_sources_by_name("failing") == m::MetricsSystem::Sources({failing}) && system.conflicts == 2,
        "non IllegalArgument registration failure propagates and leaves prior source append");
    auto no_registry = std::make_shared<Source>("null-registry");no_registry->registry.reset();
    rejects<std::logic_error>([&] { system.register_source(no_registry); });
    check(system.get_sources_by_name("null-registry").size() == 1 && system.conflicts == 2,
        "null child registry is not swallowed as duplicate-name conflict");
}
void real_context_consumer() {
    static_assert(!std::is_abstract_v<lemo::TaskContextImpl>);
    auto system = m::MetricsSystem::create_metrics_system("worker", conf());
    auto source = std::make_shared<Source>("contextSource");
    system->register_source(source);
    lemo::TaskContextImpl context(1, 2, 3, 4, 5, 6, {},
        std::make_shared<lemo::LocalProperties>(), system, lemo::executor::TaskMetrics::empty(), 1);
    check(context.get_metrics_sources("contextSource") == m::MetricsSystem::Sources({source}) &&
        context.get_metrics_sources("absent").empty(), "real concrete TaskContext delegates to actual MetricsSystem");
    system->register_source(source);
    check(context.get_metrics_sources("contextSource").size() == 2, "context observes registration, not a cached query copy");
    system->remove_source(source);
    check(context.get_metrics_sources("contextSource").size() == 1, "context observes original source removal semantics");
    lemo::TaskContextImpl no_system(1, 0, 0, 0, 0, 1, {}, {}, {}, {}, 1);
    rejects<std::logic_error>([&] { no_system.get_metrics_sources("absent"); });
    rejects<m::UnsupportedMetricsPath>([&] { system->start(); }); // Native servlet is not installed.
    rejects<std::invalid_argument>([&] { system->start(false); }); // Source running prefix remains set.
    system->stop();
    system->report();
    check(context.get_metrics_sources("contextSource").size() == 1,
        "source stop clears registry metrics, retaining registered source descriptors");
}
struct ReentrantSource : Source {
    using Source::Source;
    mutable std::function<void()> on_name;
    std::string source_name() const override {
        auto callback = std::move(on_name);
        on_name = {};
        if (callback) callback();
        return name;
    }
};
void source_monitor_and_mutation() {
    System system("worker", conf());
    auto source = std::make_shared<ReentrantSource>("first");
    auto late = std::make_shared<Source>("late");
    system.register_source(source);
    source->on_name = [&] {
        check(system.get_sources_by_name("absent").empty(), "source list monitor permits read reentry");
    };
    check(system.get_sources_by_name("first").size() == 1, "read reentry preserves original query");
    source->on_name = [&] { system.register_source(late); };
    rejects<m::MetricsSourceMutationError>([&] { system.get_sources_by_name("first"); });
    check(system.get_sources_by_name("late") == m::MetricsSystem::Sources({late}),
        "query rejection does not roll back completed reentrant registration");
    source->on_name = [&] { system.remove_source(late); };
    rejects<m::MetricsSourceMutationError>([&] { system.get_sources_by_name("first"); });
    check(system.get_sources_by_name("late").empty(), "reentrant removal is detected without vector iterator use");
    // Removing an absent reference does not mutate the source ArrayBuffer.
    source->on_name = [&] { system.remove_source(late); };
    check(system.get_sources_by_name("first").size() == 1, "absent removal does not spuriously reject query");
    auto second = std::make_shared<Source>("other");
    auto writer = std::async(std::launch::async, [&] { for (int i = 0; i < 20; ++i) system.register_source(second); });
    for (int i = 0; i < 20; ++i) check(system.get_sources_by_name("first").size() == 1, "source query serializes list mutation");
    writer.get();
    check(system.get_sources_by_name("other").size() == 20, "source lock retains all duplicate appends");
}
void polling() {
    using U = lemo::util::TimeUnit;
    m::MetricsSystem::check_minimal_polling_period(U::SECONDS, 1);
    m::MetricsSystem::check_minimal_polling_period(U::MILLISECONDS, 1000);
    m::MetricsSystem::check_minimal_polling_period(U::DAYS, 1);
    rejects<std::invalid_argument>([] { m::MetricsSystem::check_minimal_polling_period(U::MILLISECONDS, 999); });
    rejects<std::invalid_argument>([] { m::MetricsSystem::check_minimal_polling_period(U::SECONDS, -1); });
}
}

TEST(MetricsSystem, Naming) {
    naming();
}

TEST(MetricsSystem, Configuration) {
    configuration();
}

TEST(MetricsSystem, RegistrationAndRemoval) {
    registration_and_removal();
}

TEST(MetricsSystem, RealContextConsumer) {
    real_context_consumer();
}

TEST(MetricsSystem, SourceMonitorAndMutation) {
    source_monitor_and_mutation();
}

TEST(MetricsSystem, Polling) {
    polling();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
