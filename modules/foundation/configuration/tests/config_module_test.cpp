#include "gtest_runner.hpp"
#include "lemo/configuration/internal_config.hpp"
#include "lemo/configuration/python_config.hpp"
#include "lemo/configuration/tests_config.hpp"
#include "lemo/configuration/tests_config.hpp"
#include "lemo/configuration/config_builder.hpp"
#include "lemo/configuration/spark_conf.hpp"
#include <exception>
#include <future>
#include <vector>
namespace c = lemo::internal::config;
void check(bool value, const char *text) { if (!value) throw std::runtime_error(text); }
void normal() {
    std::vector<const c::Package *> values(16);
    std::vector<std::future<void>> callers;
    for (size_t i = 0; i < values.size(); ++i) callers.emplace_back(std::async(std::launch::async,
        [&values, i] { values[i] = &c::Package::get(); }));
    for (auto &caller : callers) caller.get();
    const auto &config = c::Package::get();
    for (auto *value : values) check(value == &config, "one stable module identity under concurrent initialization");
    for (const auto &entry : std::vector<c::ConfigEntryNode::Ptr>{config.executor_cores, config.executor_memory,
        config.executor_memory_overhead, config.memory_offheap_enabled, config.memory_offheap_size, config.cpus_per_task, config.dyn_allocation_enabled, config.dyn_allocation_testing, config.listener_bus_event_queue_capacity, config.listener_bus_exit_timeout, config.listener_bus_event_queue_capacity, config.listener_bus_exit_timeout, config.listener_bus_metrics_max_listener_classes_timed, config.listener_bus_log_slow_event_enabled, config.listener_bus_log_slow_event_time_threshold})
        check(c::ConfigEntryNode::find_entry(entry->key) == entry, "whole declared slice is registered with original identity");
    lemo::SparkConf conf(false);
    check(conf.get(*config.listener_bus_event_queue_capacity)==10000 &&
        config.listener_bus_event_queue_capacity->version=="2.3.0" && config.listener_bus_event_queue_capacity->is_public &&
        conf.get(*config.listener_bus_exit_timeout)==0 && config.listener_bus_exit_timeout->version=="4.0.0" &&
        config.listener_bus_exit_timeout->is_public, "queue source declarations retain defaults, visibility and versions");
    check(conf.get(*config.executor_cores) == 1 && conf.get(*config.executor_memory) == 1024 &&
        !conf.get(*config.executor_memory_overhead) && !conf.get(*config.memory_offheap_enabled) &&
        conf.get(*config.memory_offheap_size) == 0 && conf.get(*config.cpus_per_task) == 1,
        "pinned default values, units and optional absence");
    check(conf.get(*config.listener_bus_event_queue_capacity)==10000 &&
        conf.get(*config.listener_bus_exit_timeout)==0 &&
        config.listener_bus_event_queue_capacity->version=="2.3.0" &&
        config.listener_bus_exit_timeout->version=="4.0.0" &&
        config.listener_bus_event_queue_capacity->is_public && config.listener_bus_exit_timeout->is_public,
        "source event queue capacity and exit timeout metadata/defaults");
    conf.set("spark.module.substitution", "${spark.task.cpus}:${spark.executor.memory}");
    check(conf.get_with_substitution("spark.module.substitution") == "1:1g", "registry consumers see every declaration from module initialization");
    conf.set("spark.unsafe.offHeap", "true");
    check(conf.get(*config.memory_offheap_enabled), "offHeap alternative preserved");
    conf.set("spark.memory.offHeap.size", "-1");
    bool invalid = false;
    try { conf.get(*config.memory_offheap_size); } catch (const std::invalid_argument &) { invalid = true; }
    check(invalid, "negative offheap size does not bypass typed validation");
    check(!conf.get(*config.dyn_allocation_enabled) && !conf.get(*config.dyn_allocation_testing), "source dynamic flags default false");
    check(conf.get(*config.listener_bus_log_slow_event_enabled) &&
        conf.get(*config.listener_bus_log_slow_event_time_threshold) == 1000000000 &&
        !config.listener_bus_log_slow_event_enabled->is_public && !config.listener_bus_log_slow_event_time_threshold->is_public &&
        config.listener_bus_log_slow_event_enabled->version == "3.0.0", "listener timing source defaults and internal metadata");
    check(conf.get(*config.listener_bus_event_queue_capacity)==10000 &&
        conf.get(*config.listener_bus_exit_timeout)==0 &&
        config.listener_bus_event_queue_capacity->is_public && config.listener_bus_exit_timeout->is_public &&
        config.listener_bus_event_queue_capacity->version=="2.3.0" && config.listener_bus_exit_timeout->version=="4.0.0",
        "source queue capacity and exit timeout declarations retain defaults and metadata");
    check(conf.get(*config.listener_bus_metrics_max_listener_classes_timed)==128 &&
        !config.listener_bus_metrics_max_listener_classes_timed->is_public &&
        config.listener_bus_metrics_max_listener_classes_timed->version=="2.3.0", "source class-timer limit metadata and default");
    const auto &testing = c::Tests::get();
    check(!conf.get(*testing.resource_profile_manager_testing) && c::ConfigEntryNode::find_entry(testing.resource_profile_manager_testing->key) == testing.resource_profile_manager_testing,
        "manager testing declaration shares stable Tests module registry identity");
    check(c::ConfigEntryNode::find_entry(testing.resources_warning_testing->key) == testing.resources_warning_testing &&
        !conf.get(*testing.resources_warning_testing), "independent Tests module warning control");
    const auto &python = c::Python::get();
    check(&python == &c::Python::get() && c::ConfigEntryNode::find_entry(python.pyspark_executor_memory->key) == python.pyspark_executor_memory &&
        !conf.get(*python.pyspark_executor_memory), "independent Python module declaration and optional state");
    check(config.executor_memory->version == "0.7.0" && config.cpus_per_task->version == "0.5.0" &&
        config.memory_offheap_enabled->alternatives == std::vector<std::string>{"spark.unsafe.offHeap"}, "source metadata retained");
}
void poisoned(bool python) {
    const std::string key = python ? "spark.executor.pyspark.memory" : "spark.executor.memory";
    auto original = c::ConfigBuilder::create(key)->string_conf().create_with_default("preexisting");
    std::exception_ptr first_error;
    c::ConfigEntryNode::Ptr partial;
    for (int i = 0; i < 3; ++i) {
        std::exception_ptr error;
        try { if (python) c::Python::get(); else c::Package::get(); }
        catch (const std::invalid_argument &failure) {
            check(std::string(failure.what()).find(key + " already registered") != std::string::npos, "failed module never retries an earlier successfully registered field");
            error = std::current_exception();
        }
        check(bool(error), "duplicate registry declaration fails module initialization");
        if (!first_error) first_error = error;
        else check(error == first_error, "native module retains original initialization failure");
        check(c::ConfigEntryNode::find_entry(key) == original, "failed module cannot overwrite preexisting entry");
        if (!python) {
            auto cores = c::ConfigEntryNode::find_entry("spark.executor.cores");
            check(bool(cores) && (i == 0 || cores == partial), "partial prior registration survives without duplicate reconstruction");
            partial = cores;
        }
    }
    if (python) check(c::Package::get().executor_cores->key == "spark.executor.cores", "separate source module remains independently usable");
    else check(c::Python::get().pyspark_executor_memory->key == "spark.executor.pyspark.memory", "failed Package does not poison independent Python module");
}
TEST(ConfigModule, NormalInitialization) {
    normal();
}

TEST(ConfigModule, PackageInitializationFailure) {
    poisoned(false);
}

TEST(ConfigModule, PythonInitializationFailure) {
    poisoned(true);
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    // Each scenario needs a fresh process because initialization is cached.
    if (argc == 1 && testing::GTEST_FLAG(filter) == "*") {
        testing::GTEST_FLAG(filter) = "ConfigModule.NormalInitialization";
    } else if (argc == 2 && std::string(argv[1]) == "package-failure") {
        testing::GTEST_FLAG(filter) = "ConfigModule.PackageInitializationFailure";
    } else if (argc == 2 && std::string(argv[1]) == "python-failure") {
        testing::GTEST_FLAG(filter) = "ConfigModule.PythonInitializationFailure";
    } else if (argc != 1) {
        return 1;
    }
    return RUN_ALL_TESTS();
}
