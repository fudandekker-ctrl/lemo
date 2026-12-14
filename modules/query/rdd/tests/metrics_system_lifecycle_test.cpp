#include "gtest_runner.hpp"
// Oracles: Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// MetricsSystem.scala:97-120,181-242; MetricsSystemSuite's source-count and
// SPARK-37078 constructor assertions; StaticSources.scala's definitions.
// This is a native lifecycle contract fixture, not a servlet or JVM reporter.
#include "lemo/rdd/metrics_system.hpp"
#include "lemo/rdd/static_metrics_sources.hpp"
#include "lemo/rdd/histogram.hpp"
#include <algorithm>
#include <functional>
#include <iostream>
#include <type_traits>

namespace lemo::metrics {
// Equivalent to the upstream suite's private-state inspection. No runtime
// installation API is added just to bypass the not-yet-ported servlet branch.
class MetricsSystemTestProbe {
public:
    static bool running(const MetricsSystem &system) { return system.running_; }
    static size_t source_count(const MetricsSystem &system) { return system.sources_.size(); }
    static size_t sink_count(const MetricsSystem &system) { return system.sinks_.size(); }
    static std::shared_ptr<MetricRegistry> registry(const MetricsSystem &system) { return system.registry_; }
    static void omit_servlet(MetricsSystem &system) {
        system.metrics_config_->get_instance(system.instance)->remove("sink.servlet.class");
    }
};
}
namespace {
namespace m = lemo::metrics;
using Probe = m::MetricsSystemTestProbe;
void check(bool condition, const char *message) {
    if (!condition) throw std::runtime_error(message);
}
template<class Error, class F> void rejects(F action) {
    try { action(); } catch (const Error &) { return; }
    throw std::runtime_error("expected metrics lifecycle operation to reject");
}
struct Source final : m::source::Source {
    explicit Source(std::string name) : name(std::move(name)) {}
    std::string source_name() const override { return name; }
    std::shared_ptr<m::MetricRegistry> metric_registry() const override { return registry; }
    const std::string name;
    const std::shared_ptr<m::MetricRegistry> registry = std::make_shared<m::MetricRegistry>();
};
struct RecorderSink final : m::sink::Sink {
    RecorderSink(std::string name, std::vector<std::string> &events)
        : name(std::move(name)), events(events) {}
    void start() override { events.push_back("start:" + name); if (on_start) on_start(); }
    void stop() override { events.push_back("stop:" + name); if (on_stop) on_stop(); }
    void report() override { events.push_back("report:" + name); if (on_report) on_report(); }
    const std::string name;
    std::vector<std::string> &events;
    std::function<void()> on_start, on_stop, on_report;
};
struct Loader final : m::MetricsClassLoader {
    struct Construction {
        std::string name;
        std::shared_ptr<lemo::LocalProperties> properties;
        std::shared_ptr<m::MetricRegistry> registry;
    };
    std::vector<std::string> events;
    std::vector<std::shared_ptr<RecorderSink>> sinks;
    std::vector<Construction> two_argument_calls, legacy_calls;
    std::vector<std::shared_ptr<Source>> sources;
    std::function<void(const std::string &)> on_source;
    std::function<void(const std::string &, size_t)> on_sink;
    std::function<void()> on_legacy;
    bool null_source = false, null_sink = false;
    std::shared_ptr<m::source::Source> create_source(const std::string &name) override {
        events.push_back("source:" + name);
        if (on_source) on_source(name);
        if (null_source) return {};
        auto source = std::make_shared<Source>(name);
        source->registry->counter("value")->inc();
        sources.push_back(source);
        return source;
    }
    std::shared_ptr<m::sink::Sink> create_sink(const std::string &name,
        std::shared_ptr<lemo::LocalProperties> properties,
        std::shared_ptr<m::MetricRegistry> registry) override {
        events.push_back("construct:" + name);
        two_argument_calls.push_back({name, properties, registry});
        if (on_sink) on_sink(name, two_argument_calls.size());
        if (name == "legacy") throw m::MetricsConstructorNotFound("two-argument constructor missing");
        return make_sink(name);
    }
    std::shared_ptr<m::sink::Sink> create_legacy_sink(const std::string &name,
        std::shared_ptr<lemo::LocalProperties> properties,
        std::shared_ptr<m::MetricRegistry> registry, std::nullptr_t security_manager) override {
        check(security_manager == nullptr, "source legacy constructor receives null SecurityManager");
        events.push_back("legacy:" + name);
        legacy_calls.push_back({name, std::move(properties), std::move(registry)});
        if (on_legacy) on_legacy();
        return make_sink(name);
    }
    std::shared_ptr<m::sink::Sink> make_sink(const std::string &name) {
        if (null_sink) return {};
        auto sink = std::make_shared<RecorderSink>(name, events);
        sinks.push_back(sink);
        return sink;
    }
};
struct System final : m::MetricsSystem {
    using MetricsSystem::MetricsSystem;
    std::function<void()> on_destroy;
    ~System() override { if (on_destroy) on_destroy(); }
    mutable int not_running_warnings = 0;
    mutable std::vector<std::exception_ptr> source_errors;
    mutable std::vector<std::string> sink_errors;
    void log_source_error(const std::optional<std::string> &, std::exception_ptr error) const override {
        source_errors.push_back(error);
    }
    void log_sink_error(const std::string &name) const override { sink_errors.push_back(name); }
    void log_not_running() const override { ++not_running_warnings; }
};
std::shared_ptr<lemo::SparkConf> configuration() {
    return std::make_shared<lemo::SparkConf>(false);
}
void add_sink(const std::shared_ptr<lemo::SparkConf> &conf, const std::string &key,
    const std::string &class_name) {
    conf->set("spark.metrics.conf.*.sink." + key + ".class", class_name);
}
void static_sources() {
    static_assert(!std::is_copy_constructible_v<m::source::CodegenMetrics>);
    static_assert(!std::is_copy_constructible_v<m::source::HiveCatalogMetrics>);
    const auto &all = m::source::StaticSources::all_sources();
    auto codegen = m::source::CodegenMetrics::instance();
    auto hive = m::source::HiveCatalogMetrics::instance();
    struct ResetHiveCounters {
        std::shared_ptr<m::source::HiveCatalogMetrics> hive;
        ~ResetHiveCounters() { hive->reset(); }
    } reset_hive{hive};
    check(all.size() == 2 && all[0] == codegen && all[1] == hive &&
        &all == &m::source::StaticSources::all_sources(), "fixed source singleton order and identity");
    check(codegen->source_name() == "CodeGenerator" && hive->source_name() == "HiveExternalCatalog" &&
        codegen->metric_registry()->get_histograms().size() == 4 &&
        codegen->metric_registry()->get_histograms().get("sourceCodeSize") == codegen->metric_source_code_size &&
        codegen->metric_registry()->get_histograms().get("compilationTime") == codegen->metric_compilation_time &&
        codegen->metric_registry()->get_histograms().get("generatedClassSize") == codegen->metric_generated_class_bytecode_size &&
        codegen->metric_registry()->get_histograms().get("generatedMethodSize") == codegen->metric_generated_method_bytecode_size,
        "source static histogram names and actual registry objects");
    hive->reset();
    hive->increment_fetched_partitions(2); hive->increment_files_discovered(3);
    hive->increment_file_cache_hits(4); hive->increment_hive_client_calls(5);
    hive->increment_parallel_listing_job_count(-1);
    check(hive->metric_registry()->get_counters().size() == 5 &&
        hive->metric_partitions_fetched->get_count() == 2 && hive->metric_files_discovered->get_count() == 3 &&
        hive->metric_file_cache_hits->get_count() == 4 && hive->metric_hive_client_calls->get_count() == 5 &&
        hive->metric_parallel_listing_job_count->get_count() == -1, "source signed increments update actual counters");
    hive->reset();
    const auto counters = hive->metric_registry()->get_counters();
    for (const auto &entry : counters.entries())
        check(entry.second->get_count() == 0, "source reset subtracts current counts");
}
void normal_lifecycle_and_restart() {
    auto conf = configuration();
    conf->set("spark.metrics.conf.*.source.application.class", "application");
    add_sink(conf, "alpha", "modern"); add_sink(conf, "beta", "legacy");
    conf->set("spark.metrics.conf.*.sink.beta.marker", "original");
    auto loader = std::make_shared<Loader>();
    System system("worker", conf, loader); Probe::omit_servlet(system);
    loader->on_source = [&](const std::string &) {
        check(Probe::running(system) && system.get_sources_by_name("CodeGenerator").size() == 1 &&
            system.get_sources_by_name("HiveExternalCatalog").size() == 1,
            "running and original static sources precede configured source construction");
    };
    system.report(); check(loader->events.empty(), "report before first start traverses empty source sink list");
    system.start();
    check(Probe::running(system) && Probe::source_count(system) == 3 && Probe::sink_count(system) == 2,
        "source default start installs two statics, configured source and sinks");
    const auto legacy_two = std::find_if(loader->two_argument_calls.begin(), loader->two_argument_calls.end(),
        [](const auto &call) { return call.name == "legacy"; });
    check(loader->legacy_calls.size() == 1 && loader->two_argument_calls.size() == 2 &&
        legacy_two != loader->two_argument_calls.end() &&
        loader->legacy_calls[0].properties == legacy_two->properties &&
        loader->legacy_calls[0].registry == Probe::registry(system) &&
        loader->legacy_calls[0].properties->get_property("marker") == "original",
        "legacy retry keeps original Properties and exact parent registry");
    // Do not assume Scala HashMap's iteration order: compare callbacks against
    // the construction order actually chosen by this invocation.
    auto first_start = std::find_if(loader->events.begin(), loader->events.end(),
        [](const auto &event) { return event.compare(0, 6, "start:") == 0; });
    check(first_start != loader->events.end() &&
        std::none_of(first_start, loader->events.end(), [](const auto &event) {
            return event.compare(0, 10, "construct:") == 0 || event.compare(0, 7, "legacy:") == 0;
        }), "all sink constructors run before first sink starts");
    check(static_cast<size_t>(std::distance(first_start, loader->events.end())) == loader->sinks.size(),
        "exactly one initial start per retained sink");
    for (size_t i = 0; i < loader->sinks.size(); ++i)
        check(*(first_start + i) == "start:" + loader->sinks[i]->name, "sink starts follow retained sink sequence");
    const auto constructors = loader->two_argument_calls.size();
    rejects<std::invalid_argument>([&] { system.start(false); });
    check(loader->two_argument_calls.size() == constructors, "duplicate start rejects before new construction");
    for (const auto &sink : loader->sinks) sink->on_stop = [&] {
        check(Probe::running(system) && !Probe::registry(system)->get_names().values().empty(),
            "sink stop precedes registry clear and running=false");
    };
    system.report(); system.stop();
    check(!Probe::running(system) && Probe::registry(system)->get_names().values().empty() &&
        Probe::source_count(system) == 3 && Probe::sink_count(system) == 2,
        "stop clears registry only, retaining source and sink lists");
    auto after_stop = loader->events.size(); system.report();
    check(loader->events.size() == after_stop + 2, "report does not require running and reports retained stopped sinks");
    Probe::registry(system)->counter("manual.after.stop");
    system.stop();
    check(system.not_running_warnings == 1 && Probe::registry(system)->get_counters().get("manual.after.stop"),
        "stop while not running does not clear manually registered metrics");
    loader->on_source = {}; // Second start reuses the original lists by design.
    for (const auto &sink : loader->sinks) sink->on_stop = {};
    system.start(false);
    check(Probe::source_count(system) == 3 && Probe::sink_count(system) == 4 && loader->sinks.size() == 4,
        "restart(false) skips sources but appends new sinks and retains old ones");
    system.stop();
}
void skip_sources_and_never_started_stop() {
    auto conf = configuration(); conf->set("spark.metrics.conf.*.source.ignored.class", "must-not-load");
    add_sink(conf, "ordinary", "sink");
    conf->set("spark.metrics.conf.*.sink.ignored.period", "10");
    auto loader = std::make_shared<Loader>();
    System system("worker", conf, loader); Probe::omit_servlet(system);
    auto manual = Probe::registry(system)->counter("manual"); manual->inc(9);
    system.stop(); check(manual->get_count() == 9 && Probe::registry(system)->get_counters().get("manual") == manual,
        "never-started stop leaves registry unchanged");
    system.start(false);
    check(loader->sources.empty() && Probe::source_count(system) == 0 && loader->sinks.size() == 1,
        "false skips both static and configured sources, not configured sinks");
    system.stop();
}
void failures_preserve_source_state() {
    auto conf = configuration(); add_sink(conf, "one", "one"); add_sink(conf, "two", "two");
    auto loader = std::make_shared<Loader>(); System system("worker", conf, loader); Probe::omit_servlet(system);
    auto original = std::make_exception_ptr(std::runtime_error("second constructor failed"));
    loader->on_sink = [&](const std::string &, size_t call) { if (call == 2) std::rethrow_exception(original); };
    try { system.start(false); throw std::logic_error("missing constructor rejection"); }
    catch (...) { check(std::current_exception() == original, "ordinary sink construction failure preserves original exception"); }
    check(Probe::running(system) && Probe::sink_count(system) == 1 && loader->legacy_calls.empty() &&
        system.sink_errors.size() == 1 && std::none_of(loader->events.begin(), loader->events.end(),
            [](const auto &e) { return e.compare(0, 6, "start:") == 0; }),
        "failed construction keeps partial sinks/running, does not fallback or start earlier sinks");
    system.report(); check(loader->events.back() == "report:" + loader->sinks.front()->name,
        "report visits retained sink even after failed startup");
    system.stop();

    auto stop_loader = std::make_shared<Loader>(); System stopping("worker", conf, stop_loader);
    Probe::omit_servlet(stopping); stopping.start(false);
    auto counter = Probe::registry(stopping)->counter("retained");
    auto stop_error = std::make_exception_ptr(std::runtime_error("first stop failed"));
    stop_loader->sinks.front()->on_stop = [&] { std::rethrow_exception(stop_error); };
    auto before = stop_loader->events.size();
    try { stopping.stop(); throw std::logic_error("missing stop rejection"); }
    catch (...) { check(std::current_exception() == stop_error, "sink stop preserves original failure"); }
    check(Probe::running(stopping) && Probe::registry(stopping)->get_counters().get("retained") == counter &&
        stop_loader->events.size() == before + 1, "stop failure skips later sinks, registry clear and running reset");
    stop_loader->sinks.front()->on_stop = {}; stopping.stop();
}
void source_errors_and_missing_constructors() {
    auto conf = configuration(); conf->set("spark.metrics.conf.*.source.bad.class", "bad")
        .set("spark.metrics.conf.*.source.good.class", "good");
    auto loader = std::make_shared<Loader>(); System system("worker", conf, loader); Probe::omit_servlet(system);
    auto error = std::make_exception_ptr(std::runtime_error("source construction failed"));
    loader->on_source = [&](const std::string &name) { if (name == "bad") std::rethrow_exception(error); };
    system.start();
    check(system.source_errors == std::vector<std::exception_ptr>{error} &&
        system.get_sources_by_name("good").size() == 1 && Probe::source_count(system) == 3 && Probe::running(system),
        "ordinary source constructor error is recorded and other sources continue");
    system.stop();
    auto legacy_conf = configuration(); add_sink(legacy_conf, "ordinary", "legacy");
    auto legacy_loader = std::make_shared<Loader>(); System legacy("worker", legacy_conf, legacy_loader);
    Probe::omit_servlet(legacy); legacy_loader->on_legacy = [&] { std::rethrow_exception(error); };
    try { legacy.start(false); throw std::logic_error("missing legacy rejection"); }
    catch (...) { check(std::current_exception() == error, "legacy constructor failure propagates"); }
    check(legacy_loader->two_argument_calls.size() == 1 && legacy_loader->legacy_calls.size() == 1 &&
        Probe::sink_count(legacy) == 0 && Probe::running(legacy), "only missing constructor triggers one legacy attempt");
    legacy.stop();
}
void callback_failures_and_reentry() {
    auto conf = configuration(); add_sink(conf, "one", "one"); add_sink(conf, "two", "two");
    auto loader = std::make_shared<Loader>(); System system("worker", conf, loader); Probe::omit_servlet(system);
    const auto error = std::make_exception_ptr(std::runtime_error("sink callback failed"));
    loader->on_sink = [&](const std::string &, size_t call) {
        if (call == 2) loader->sinks.front()->on_start = [&] { std::rethrow_exception(error); };
    };
    try { system.start(false); throw std::logic_error("missing start failure"); }
    catch (...) { check(std::current_exception() == error, "sink start callback keeps original failure"); }
    check(Probe::running(system) && Probe::sink_count(system) == 2 &&
        std::count_if(loader->events.begin(), loader->events.end(), [](const auto &event) {
            return event.compare(0, 6, "start:") == 0;
        }) == 1 && system.sink_errors.empty(),
        "start callback failure leaves running/list intact, skips later starts and is not constructor error");
    loader->on_sink = {}; loader->sinks.front()->on_start = {};
    loader->sinks.front()->on_report = [&] { std::rethrow_exception(error); };
    auto before = loader->events.size();
    try { system.report(); throw std::logic_error("missing report failure"); }
    catch (...) { check(std::current_exception() == error, "report callback keeps original failure"); }
    check(loader->events.size() == before + 1 && Probe::running(system), "report stops at first failure without resetting running");
    loader->sinks.front()->on_report = {}; system.stop();

    auto reentrant_loader = std::make_shared<Loader>();
    System reentrant("worker", conf, reentrant_loader); Probe::omit_servlet(reentrant); reentrant.start(false);
    bool changed = false;
    reentrant_loader->sinks.front()->on_report = [&] {
        if (!changed) { changed = true; reentrant.stop(); reentrant.start(false); }
    };
    rejects<m::MetricsSourceMutationError>([&] { reentrant.report(); });
    check(Probe::running(reentrant) && Probe::sink_count(reentrant) == 4,
        "source checked foreach rejects reentrant sink-list growth, preserving completed stop/restart");
    reentrant.stop();
}
void callback_releases_last_external_system_owner() {
    auto conf = configuration(); add_sink(conf, "one", "one"); add_sink(conf, "two", "two");
    auto loader = std::make_shared<Loader>();
    bool destroyed = false, destroyed_after_clear = false, later_sink_while_alive = false;
    std::shared_ptr<m::MetricRegistry> registry;
    auto system = std::make_shared<System>("worker", conf, loader);
    std::weak_ptr<System> weak = system;
    Probe::omit_servlet(*system); system->start(false);
    registry = Probe::registry(*system);
    auto counter = registry->counter("owned.until.stop");
    system->on_destroy = [&] {
        destroyed = true;
        destroyed_after_clear = registry->get_names().values().empty();
    };
    loader->sinks.front()->on_stop = [&] {
        check(!weak.expired(), "original shared system is alive at first stop callback");
        system.reset();
        check(!weak.expired() && !destroyed && registry->get_counters().get("owned.until.stop") == counter,
            "callback release does not destroy in-flight original system or clear registry early");
    };
    loader->sinks.back()->on_stop = [&] {
        later_sink_while_alive = !weak.expired() && !destroyed &&
            registry->get_counters().get("owned.until.stop") == counter;
    };
    system->stop();
    check(!system && weak.expired() && destroyed && destroyed_after_clear && later_sink_while_alive,
        "same instance lives through later sinks and registry clear, then dies on completed call return");
}
struct ReleasingSource final : m::source::Source {
    explicit ReleasingSource(bool &destroyed) : destroyed(destroyed) { registry->counter("value"); }
    ~ReleasingSource() override { destroyed = true; }
    std::string source_name() const override {
        if (on_name) on_name();
        check(!destroyed, "source object remains alive through its original getter");
        return "released";
    }
    std::shared_ptr<m::MetricRegistry> metric_registry() const override { return registry; }
    bool &destroyed;
    std::function<void()> on_name;
    const std::shared_ptr<m::MetricRegistry> registry = std::make_shared<m::MetricRegistry>();
};
void source_argument_owns_original_object_across_getter() {
    bool destroyed = false;
    bool removed_destroyed = false;
    System system("worker", configuration());
    auto concrete = std::make_shared<ReleasingSource>(destroyed);
    std::shared_ptr<m::source::Source> source = concrete;
    std::weak_ptr<m::source::Source> weak = source;
    concrete->on_name = [&] {
        source.reset();
        check(!weak.expired() && !destroyed, "registry naming holds same source after caller releases its argument");
    };
    concrete.reset();
    const auto registry_name = system.build_registry_name(source);
    // C++ permits destruction of a by-value parameter at the enclosing full
    // expression's end. Observe release only after that call statement ends.
    check(registry_name == "released" && !source && weak.expired() && destroyed,
        "naming parameter releases original source after the completed call expression");

    auto removed_concrete = std::make_shared<ReleasingSource>(removed_destroyed);
    std::shared_ptr<m::source::Source> removed = removed_concrete;
    std::weak_ptr<m::source::Source> removed_weak = removed;
    system.register_source(removed);
    removed_concrete->on_name = [&] {
        removed.reset();
        check(!removed_weak.expired() && !removed_destroyed,
            "remove keeps same source after list removal and caller-reference reset");
    };
    removed_concrete.reset();
    system.remove_source(removed);
    check(!removed && removed_weak.expired() && removed_destroyed &&
        system.get_sources_by_name("released").empty() &&
        !Probe::registry(system)->get_counters().get("released.value"),
        "remove owns source through naming and prefix cleanup, then releases it");
}
void unsupported_and_null_objects() {
    System default_system("worker", configuration());
    rejects<m::UnsupportedMetricsPath>([&] { default_system.start(); });
    check(Probe::running(default_system) && Probe::source_count(default_system) == 2 &&
        Probe::sink_count(default_system) == 0, "default servlet refusal happens after source startup prefix");
    rejects<std::invalid_argument>([&] { default_system.start(false); });
    default_system.stop(); check(!Probe::running(default_system), "real stop handles partial default startup");
    auto source_conf = configuration(); source_conf->set("spark.metrics.conf.*.source.one.class", "one");
    System no_loader("worker", source_conf); Probe::omit_servlet(no_loader);
    rejects<m::UnsupportedMetricsPath>([&] { no_loader.start(); });
    check(Probe::running(no_loader) && no_loader.source_errors.empty(), "absent native loader is explicit unsupported capability");
    no_loader.stop();
    auto loader = std::make_shared<Loader>(); loader->null_source = true;
    System null_source("worker", source_conf, loader); Probe::omit_servlet(null_source); null_source.start();
    check(null_source.source_errors.size() == 1 && Probe::source_count(null_source) == 2,
        "null source object is rejected and recorded rather than registered"); null_source.stop();
    auto sink_conf = configuration(); add_sink(sink_conf, "ordinary", "one");
    System no_sink_loader("worker", sink_conf); Probe::omit_servlet(no_sink_loader);
    rejects<m::UnsupportedMetricsPath>([&] { no_sink_loader.start(false); }); no_sink_loader.stop();
    auto null_loader = std::make_shared<Loader>(); null_loader->null_sink = true;
    System null_sink("worker", sink_conf, null_loader); Probe::omit_servlet(null_sink);
    rejects<std::logic_error>([&] { null_sink.start(false); });
    check(Probe::sink_count(null_sink) == 0 && null_sink.sink_errors.size() == 1,
        "null sink is rejected and never retained as a runnable reporter"); null_sink.stop();
    auto fatal_loader = std::make_shared<Loader>();
    fatal_loader->on_source = [](const std::string &) { throw std::bad_alloc(); };
    System fatal("worker", source_conf, fatal_loader); Probe::omit_servlet(fatal);
    rejects<std::bad_alloc>([&] { fatal.start(); });
    check(fatal.source_errors.empty() && Probe::running(fatal), "native allocation failure is not swallowed as ordinary source exception");
    fatal.stop();
    auto nonstandard_loader = std::make_shared<Loader>();
    nonstandard_loader->on_source = [](const std::string &) { throw 37; };
    System nonstandard("worker", source_conf, nonstandard_loader); Probe::omit_servlet(nonstandard);
    rejects<int>([&] { nonstandard.start(); });
    check(nonstandard.source_errors.empty() && Probe::running(nonstandard), "non-standard native failure bypasses ordinary source catch");
    nonstandard.stop();
    auto unsupported_loader = std::make_shared<Loader>();
    unsupported_loader->on_source = [](const std::string &) { throw m::UnsupportedMetricsPath("unported source"); };
    System unsupported("worker", source_conf, unsupported_loader); Probe::omit_servlet(unsupported);
    rejects<m::UnsupportedMetricsPath>([&] { unsupported.start(); });
    check(unsupported.source_errors.empty(), "unsupported native source is not silently omitted by constructor error policy");
    unsupported.stop();
}
}

TEST(MetricsSystemLifecycle, StaticSources) {
    static_sources();
}

TEST(MetricsSystemLifecycle, NormalLifecycleAndRestart) {
    normal_lifecycle_and_restart();
}

TEST(MetricsSystemLifecycle, SkipSourcesAndNeverStartedStop) {
    skip_sources_and_never_started_stop();
}

TEST(MetricsSystemLifecycle, FailuresPreserveSourceState) {
    failures_preserve_source_state();
}

TEST(MetricsSystemLifecycle, SourceErrorsAndMissingConstructors) {
    source_errors_and_missing_constructors();
}

TEST(MetricsSystemLifecycle, CallbackFailuresAndReentry) {
    callback_failures_and_reentry();
}

TEST(MetricsSystemLifecycle, CallbackReleasesLastExternalSystemOwner) {
    callback_releases_last_external_system_owner();
}

TEST(MetricsSystemLifecycle, SourceArgumentOwnsOriginalObjectAcrossGetter) {
    source_argument_owns_original_object_across_getter();
}

TEST(MetricsSystemLifecycle, UnsupportedAndNullObjects) {
    unsupported_and_null_objects();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
