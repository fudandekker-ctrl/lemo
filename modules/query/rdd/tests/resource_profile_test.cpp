#include "gtest_runner.hpp"
#include "context_fixture.hpp"
#include "lemo/rdd/resource_profile_manager.hpp"
#include "lemo/rdd/rdd.hpp"
#include "lemo/rdd/task_resource_requests.hpp"
#include "lemo/rdd/resource_utils.hpp"
#include "lemo/rdd/utils.hpp"
#include "lemo/rdd/shuffle_services.hpp"
#include "lemo/configuration/internal_config.hpp"
#include "lemo/configuration/python_config.hpp"
#include <cstdlib>
#include "lemo/configuration/java_number_parsing.hpp"
#include "lemo/configuration/spark_exception.hpp"
#include <cfenv>
#include <cstring>
#include <vector>
#include "lemo/rdd/executor_resource_requests.hpp"
#include <atomic>
#include <cmath>
#include <functional>
#include <future>
#include <iostream>
#include <limits>
#include <set>
#include <thread>
#include <vector>
namespace {
namespace res = lemo::resource;
using Profile = res::ResourceProfile;
using Executor = res::ExecutorResourceRequest;
using Task = res::TaskResourceRequest;
void check(bool value, const char *message) {
    if (!value) throw std::runtime_error(message);
}
template<class F> void rejects(F action, const std::string &message) {
    try { action(); }
    catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error("expected resource refusal: " + message);
}
class DerivedExecutor : public Executor { public: using Executor::Executor; };
class DerivedTask : public Task { public: using Task::Task; };
Profile::TaskRequests tasks(double amount) {
    return {{"gpu", std::make_shared<Task>("gpu", amount)}};
}
class ResourceEnv : public lemo::SparkEnv {
public:
    std::shared_ptr<lemo::SparkConf> configuration;
    const lemo::SparkConf &conf() const override {
        if (!configuration) return lemo::SparkEnv::conf();
        return *configuration;
    }
    std::shared_ptr<lemo::serializer::Serializer> serializer() const override { throw std::logic_error("unused serializer"); }
    std::shared_ptr<lemo::shuffle::ShuffleManager> shuffle_manager() const override { throw std::logic_error("unused shuffle"); }
    std::shared_ptr<lemo::shuffle::ShuffleWriteProcessor> new_shuffle_write_processor() const override { throw std::logic_error("unused writer"); }
};
void resource_slots() {
    using U = res::ResourceUtils;
    lemo::SparkConf conf(false);conf.set_master("yarn").set("spark.executor.cores", "1");
    Profile cpu({{"gpu", std::make_shared<Executor>("gpu", 2)}}, tasks(1));
    check(cpu.limiting_resource(conf) == "cpus" && cpu.max_tasks_per_executor(conf) == 1 && cpu.is_cores_limit_known(), "source CPU limit and fallback");
    check(cpu.get_num_slots_per_address("cores", conf) == 1 && cpu.get_num_slots_per_address("gpu", conf) == 1, "source slots use cores key, not cpus");
    rejects([&] { cpu.get_num_slots_per_address("cpus", conf); }, "doesn't exist");
    lemo::SparkConf standalone(false);standalone.set_master("spark://testing");
    Profile custom({{"cores", std::make_shared<Executor>("cores", 4)}, {"gpu", std::make_shared<Executor>("gpu", 2)}}, tasks(1));
    check(custom.limiting_resource(standalone) == "gpu" && custom.max_tasks_per_executor(standalone) == 2 && !custom.is_cores_limit_known(),
        "profile cores alone do not enable source core check");
    standalone.set("spark.executor.cores", "1");
    check(custom.max_tasks_per_executor(standalone) == 2 && !custom.is_cores_limit_known(), "first calculation cached across configuration changes");
    Profile empty({}, {});lemo::SparkConf no_cores(false);no_cores.set_master("spark://testing");
    check(empty.limiting_resource(no_cores).empty() && empty.max_tasks_per_executor(no_cores) == 1 && !empty.is_cores_limit_known(), "unknown no-resource source default");
    Profile bad_cpu({}, {{"cpus", std::make_shared<Task>("cpus", 0)}});
    rejects([&] { bad_cpu.max_tasks_per_executor(conf); }, "CPUs per task");
    check(!bad_cpu.is_cores_limit_known(), "CPU positivity fails before known flag");
    Profile fallback({}, {{"cpus", std::make_shared<Task>("cpus", 2)}});
    rejects([&] { fallback.max_tasks_per_executor(conf); }, "has to be >=");
    check(fallback.is_cores_limit_known(), "source sets known flag before executor CPU validation fails");
    conf.set("spark.executor.cores", "4");
    check(fallback.max_tasks_per_executor(conf) == 2, "prepublication failure can retry from new config");
    Profile missing({}, tasks(1));
    rejects([&] { missing.limiting_resource(conf); }, "following task configs: gpu");
    check(missing.is_cores_limit_known(), "custom missing failure preserves early known flag");
    Profile small({{"gpu", std::make_shared<Executor>("gpu", 1)}}, tasks(2));
    rejects([&] { small.max_tasks_per_executor(no_cores); }, "task resource request amount of 2.0");
    Profile fractional({{"gpu", std::make_shared<Executor>("gpu", 3)}}, tasks(0.5));
    check(fractional.max_tasks_per_executor(no_cores) == 6 && fractional.get_num_slots_per_address("gpu", no_cores) == 2, "fractional address sharing");
    Profile wrapped({{"gpu", std::make_shared<Executor>("gpu", int64_t(1) << 62)}}, tasks(0.25));
    check(wrapped.max_tasks_per_executor(no_cores) == 0, "source long multiply wraps before narrowing rather than saturating or clamping");
    lemo::SparkConf warning(false);warning.set_master("yarn").set("spark.executor.cores", "4").set("spark.resources.warnings.testing", "true");
    Profile gpu_limit({{"cores", std::make_shared<Executor>("cores", 4)}, {"gpu", std::make_shared<Executor>("gpu", 1)}}, tasks(1));
    rejects([&] { gpu_limit.max_tasks_per_executor(warning); }, "resource gpu limiting the number of runnable tasks per executor to: 1");
    check(gpu_limit.max_tasks_per_executor(warning) == 1 && gpu_limit.limiting_resource(warning) == "gpu" &&
        gpu_limit.get_num_slots_per_address("gpu", warning) == 1, "warning exception occurs after all caches publish; getters do not rethrow");
    warning.set("spark.executor.cores", "10");
    Profile cpu_limit({{"cores", std::make_shared<Executor>("cores", 10)}, {"gpu", std::make_shared<Executor>("gpu", 1)}},
        {{"cpus", std::make_shared<Task>("cpus", 2)}, {"gpu", std::make_shared<Task>("gpu", 0.1)}});
    rejects([&] { U::warn_on_wasted_resources(cpu_limit, warning); }, "task = 0.1/10, runnable tasks = 10");
    check(cpu_limit.max_tasks_per_executor(warning) == 5 && cpu_limit.limiting_resource(warning) == "cpus", "source warning recursion terminates through published cache");
    lemo::SparkConf explicit_conf(false);explicit_conf.set_master("spark://testing").set("spark.resources.warnings.testing", "true");
    Profile explicit_profile({{"gpu", std::make_shared<Executor>("gpu", 2)}}, tasks(1));
    rejects([&] { U::warn_on_wasted_resources(explicit_profile, explicit_conf, 1); }, "resource cpus limiting the number of runnable tasks per executor to: 1");
    check(explicit_profile.max_tasks_per_executor(explicit_conf) == 2 && !explicit_profile.is_cores_limit_known(), "explicit warning cores update only local limit, not profile cache");
    lemo::SparkConf dynamic(false);
    check(!lemo::util::Utils::is_dynamic_allocation_enabled(dynamic), "dynamic disabled default");
    dynamic.set("spark.dynamicAllocation.enabled", "true").set_master("yarn");
    check(lemo::util::Utils::is_dynamic_allocation_enabled(dynamic), "source dynamic nonlocal enabled");
    dynamic.set_master("local[2]");check(!lemo::util::Utils::is_dynamic_allocation_enabled(dynamic), "local mode disables dynamic");
    dynamic.set("spark.dynamicAllocation.testing", "true");check(lemo::util::Utils::is_dynamic_allocation_enabled(dynamic), "source local testing override");
    dynamic.set_master("local-cluster[2,1,1024]").set("spark.dynamicAllocation.testing", "bad");
    check(lemo::util::Utils::is_dynamic_allocation_enabled(dynamic), "local-cluster is nonlocal and testing flag is lazy");
    auto old_env = lemo::SparkEnv::get();
    struct Restore { std::shared_ptr<lemo::SparkEnv> previous;~Restore() { lemo::SparkEnv::set(previous);Profile::clear_default_profile(); } } restore{old_env};
    lemo::SparkEnv::set({});
    res::TaskResourceProfile task_profile(tasks(0.7));
    check(task_profile.get_custom_executor_resources().empty(), "real null-env source branch");
    auto env = std::make_shared<ResourceEnv>();lemo::SparkEnv::set(env);
    rejects([&] { task_profile.get_custom_executor_resources(); }, "configuration is not connected");
    env->configuration = std::make_shared<lemo::SparkConf>(false);
    auto &environment_conf = *env->configuration;
    environment_conf.set_master("spark://testing").set("spark.executor.cores", "2").set("spark.executor.resource.gpu.amount", "2");
    Profile::clear_default_profile();
    auto inherited = task_profile.get_custom_executor_resources();
    auto default_profile = Profile::get_or_create_default_profile(environment_conf);
    check(inherited.at("gpu") == default_profile->executor_resources.at("gpu"), "static task-only profile inherits original custom default request");
    check(task_profile.max_tasks_per_executor(environment_conf) == 2 && task_profile.get_num_slots_per_address("gpu", environment_conf) == 1,
        "real Env/default branch computes task-only fraction domain");
    environment_conf.set("spark.dynamicAllocation.enabled", "true");
    res::TaskResourceProfile dynamic_profile(tasks(0.7));
    check(dynamic_profile.get_custom_executor_resources().empty(), "dynamic task-only source branch keeps its own executor resources");
    rejects([&] { dynamic_profile.limiting_resource(environment_conf); }, "following task configs: gpu");
    Profile concurrent({{"gpu", std::make_shared<Executor>("gpu", 2)}}, tasks(0.5));
    std::vector<std::future<void>> readers;
    for (int i = 0; i < 8; ++i) readers.push_back(std::async(std::launch::async, [&] {
        check(concurrent.max_tasks_per_executor(no_cores) == 4 && concurrent.get_num_slots_per_address("gpu", no_cores) == 2,
            "concurrent source calculation produces complete cache state");
    }));
    for (auto &thread : readers) thread.get();
}
class ObservingConf : public lemo::SparkConf {
public:
    ObservingConf() : lemo::SparkConf(false) {}
    std::function<void()> observe;
    std::optional<std::string> get_option(const std::string &key) const override {
        if (key == "spark.master" && observe) observe();
        return lemo::SparkConf::get_option(key);
    }
};
class ScopedEnvironment {
public:
    ScopedEnvironment(const char *name, const char *value) : name_(name) {
        if (const auto *old = std::getenv(name)) old_ = old;
        check((value ? setenv(name, value, 1) : unsetenv(name)) == 0, "set isolated process environment");
    }
    ~ScopedEnvironment() { if (old_) setenv(name_.c_str(), old_->c_str(), 1); else unsetenv(name_.c_str()); }
    ScopedEnvironment(const ScopedEnvironment &) = delete;
    ScopedEnvironment &operator=(const ScopedEnvironment &) = delete;
private:
    std::string name_;
    std::optional<std::string> old_;
};
void default_profiles() {
    namespace c = lemo::internal::config;
    using lemo::util::Utils;
    ScopedEnvironment executor_env("SPARK_EXECUTOR_MEMORY", nullptr), legacy_env("SPARK_MEM", nullptr);
    struct Clear { ~Clear() { Profile::clear_default_profile(); } } clear;
    Profile::clear_default_profile();
    lemo::SparkConf conf(false);
    auto initial = Profile::get_or_create_default_profile(conf);
    check(initial->id() == 0 && initial->executor_resources.size() == 3 && initial->task_resources.size() == 1 &&
        initial->get_executor_cores() == 1 && initial->get_executor_memory() == 1024 && initial->get_task_cpus() == 1 &&
        initial->executor_resources.at("offHeap")->amount == 0 && !initial->get_pyspark_memory(), "source default resources and optional absence");
    conf.set("spark.executor.memory", "4g");
    check(Profile::get_or_create_default_profile(conf) == initial, "cached default retains original profile despite later settings");
    auto application = Profile::re_init_default_profile(conf);
    check(application != initial && application->get_executor_memory() == 4096 && initial->get_executor_memory() == 1024,
        "clear/recreate preserves external old profile and installs fresh default");
    conf.set("spark.executor.cores", "4").set("spark.executor.pyspark.memory", "2g")
        .set("spark.executor.memoryOverhead", "1g").set("spark.memory.offHeap.enabled", "true")
        .set("spark.memory.offHeap.size", "3m").set("spark.task.resource.gpu.amount", "0.33")
        .set("spark.executor.resource.gpu.amount", "2").set("spark.executor.resource.gpu.discoveryScript", "script");
    application = Profile::re_init_default_profile(conf);
    auto summary = Profile::get_default_profile_executor_resources(conf);
    check(application->executor_resources.size() == 6 && application->task_resources.size() == 2 &&
        application->get_executor_cores() == 4 && application->get_executor_memory() == 4096 &&
        application->get_pyspark_memory() == 2048 && application->executor_resources.at("offHeap")->amount == 3 &&
        application->task_resources.at("gpu")->amount == 0.33, "source application-level CPU/memory/custom default pipeline");
    check(summary->cores == 4 && summary->memory_off_heap_mib == 3 && summary->memory_overhead_mib == 1024 &&
        summary->pyspark_memory_mib == 2048 && summary->custom_resources.at("gpu") == application->executor_resources.at("gpu"),
        "summary retains source amounts and same custom request objects");
    lemo::SparkConf standalone(false);standalone.set_master("spark://cluster");
    auto sparse = Profile::re_init_default_profile(standalone);
    check(!sparse->get_executor_cores() && sparse->get_executor_memory() == 1024 &&
        !Profile::get_default_profile_executor_resources(standalone)->cores, "standalone has no invented executor cores");
    standalone.set_master("local-cluster[2,1,1024]").set("spark.executor.memory", "3145728");
    check(Profile::re_init_default_profile(standalone)->get_executor_memory() == 3, "raw standalone/local-cluster unit-free memory means bytes");
    standalone.set("spark.executor.cores", " 2 ");
    rejects([&] { Profile::re_init_default_profile(standalone); }, "For input string");
    standalone.set_master("yarn");
    auto typed = Profile::re_init_default_profile(standalone);
    check(typed->get_executor_cores() == 2 && typed->get_executor_memory() == 3145728, "ordinary master uses typed trim and MiB units");
    {
        ScopedEnvironment old("SPARK_MEM", "5g");
        check(lemo::SparkContext::executor_memory_in_mb(lemo::SparkConf(false)) == 5120, "legacy environment memory fallback");
        ScopedEnvironment current("SPARK_EXECUTOR_MEMORY", "2g");
        check(lemo::SparkContext::executor_memory_in_mb(lemo::SparkConf(false)) == 2048, "current environment wins over legacy");
        lemo::SparkConf explicit_value(false);explicit_value.set("spark.executor.memory", "3g");
        check(lemo::SparkContext::executor_memory_in_mb(explicit_value) == 3072, "raw explicit memory wins over both environment sources");
    }
    check(Utils::memory_string_to_mb("1") == 0 && Utils::memory_string_to_mb("1048575") == 0 &&
        Utils::memory_string_to_mb("3145728") == 3 && Utils::memory_string_to_mb("5000k") == 4 &&
        Utils::memory_string_to_mb("2g") == 2048, "source Utils memory unit/truncation assertions");
    lemo::SparkConf offheap(false);
    check(Utils::executor_off_heap_memory_size_as_mb(offheap) == 0, "disabled offheap default");
    offheap.set("spark.unsafe.offHeap", "true");
    rejects([&] { Utils::executor_off_heap_memory_size_as_mb(offheap); }, "must be > 0");
    Executor offheap_request("offHeap", 41);
    check(Profile::executor_off_heap_memory_size_as_mb(offheap, offheap_request) == 41,
        "request helper uses MiB request amount rather than global byte size");
    offheap.set("spark.memory.offHeap.size", "50m");
    check(Utils::executor_off_heap_memory_size_as_mb(offheap) == 50, "source enabled offheap and alternative binding");
    offheap.set("spark.memory.offHeap.size", "2251799813685248");
    rejects([&] { Utils::executor_off_heap_memory_size_as_mb(offheap); }, "must be > 0");
    offheap.set("spark.memory.offHeap.size", "-1");
    rejects([&] { Utils::executor_off_heap_memory_size_as_mb(offheap); }, "must not be negative");
    ObservingConf failures;failures.set("spark.executor.memory", "bad");
    Profile::clear_default_profile();
    rejects([&] { Profile::get_or_create_default_profile(failures); }, "Size must be specified");
    failures.set("spark.executor.memory", "2g").set("spark.task.resource.gpu.amount", "0.7");
    Profile before({}, {});
    rejects([&] { Profile::get_or_create_default_profile(failures); }, "<= 0.5");
    Profile after({}, {});
    check(after.id() == before.id() + 1, "failed default profile validation does not consume ID");
    failures.set("spark.executor.memory", "4g");
    auto stale = Profile::get_default_profile_executor_resources(failures);
    check(stale->executor_memory_mib == 2048, "summary survives later profile validation failure and getter does not retry");
    failures.set("spark.task.resource.gpu.amount", "0.5");
    int observations = 0;
    failures.observe = [&] {
        check(Profile::get_default_profile_executor_resources(failures) == stale,
            "reentrant config observation can read prior summary under source monitor");
        ++observations;
    };
    auto recovered = Profile::get_or_create_default_profile(failures);
    failures.observe = {};
    check(observations == 2, "both source master reads occur with reentrant monitor semantics");
    check(recovered->get_executor_memory() == 4096 && Profile::get_default_profile_executor_resources(failures) != stale,
        "unpublished profile retries from current config and replaces summary");
    Profile before_clear({}, {});
    Profile::clear_default_profile();
    auto recreated = Profile::get_or_create_default_profile(failures);
    Profile after_clear({}, {});
    check(recreated->id() == 0 && after_clear.id() == before_clear.id() + 2, "clear does not rewind allocator and new default consumes then overrides one ID");
    lemo::SparkConf lazy(false);lazy.set("spark.task.cpus", "bad");
    check(Profile::get_task_cpus_or_default_for_profile(*recreated, lazy) == 1, "present profile cpus avoids fallback evaluation");
    Profile without_cpus({}, {});
    rejects([&] { Profile::get_task_cpus_or_default_for_profile(without_cpus, lazy); }, "should be int");
    lemo::SparkConf collisions(false);collisions.set("spark.executor.resource.cores.amount", "7");
    auto collided = Profile::re_init_default_profile(collisions);
    auto collision_summary = Profile::get_default_profile_executor_resources(collisions);
    check(collided->get_executor_cores() == 7 && collision_summary->cores == 1 && collision_summary->custom_resources.count("cores"),
        "custom configured key replacement does not rewrite prior summary builtin amount");
    Profile::clear_default_profile();
    lemo::SparkConf concurrent_conf(false);
    std::vector<Profile::Ptr> defaults(16);
    std::vector<std::future<void>> threads;
    for (size_t i = 0; i < defaults.size(); ++i) threads.push_back(std::async(std::launch::async, [&defaults, &concurrent_conf, i] {
        defaults[i] = Profile::get_or_create_default_profile(concurrent_conf);
    }));
    for (auto &thread : threads) thread.get();
    for (auto &value : defaults) check(value == defaults.front(), "concurrent create returns one original default");
}
void resource_configuration() {
    using res::ResourceID;
    using res::ResourceUtils;
    using P = lemo::internal::config::JavaNumberParsing;
    auto id = std::make_shared<ResourceID>("spark.executor", "gpu");
    ResourceID same_id("spark.executor", "gpu"), other_id("spark.task", "gpu");
    check(id->equals(same_id) && id->hash_code() == same_id.hash_code() && !id->equals(other_id), "resource identity includes component and name");
    check(id->conf_prefix() == "spark.executor.resource.gpu." && id->amount_conf() == "spark.executor.resource.gpu.amount" &&
        id->discovery_script_conf() == "spark.executor.resource.gpu.discoveryScript" && id->vendor_conf() == "spark.executor.resource.gpu.vendor",
        "resource ID derives exact source configuration keys");
    ResourceID equal("spark.executor", "gpu");check(id->equals(equal) && id->hash_code() == equal.hash_code(), "resource ID field identity");
    lemo::SparkConf conf(false);
    conf.set(id->amount_conf(), "2");
    auto request = ResourceUtils::parse_resource_request(conf, id);
    check(request->id == id && request->amount == 2 && !request->vendor && !request->discovery_script, "original source ID and absent optionals retained");
    conf.set(id->vendor_conf(), "").set(id->discovery_script_conf(), "script");
    auto with_options = ResourceUtils::parse_resource_request(conf, id);
    check(with_options->vendor == "" && with_options->discovery_script == "script" && !request->equals(*with_options), "present-empty optional differs from absent");
    res::ResourceRequest same(id, 2, "script", "");check(same.equals(*with_options) && same.hash_code() == with_options->hash_code(), "request value equality and hash");
    conf.set("spark.executor.resource.fpga.amount", "0").set("spark.task.resource.other.amount", "4");
    check(ResourceUtils::list_resource_ids(conf, "spark.executor").size() == 2 && ResourceUtils::parse_all_resource_requests(conf, "spark.executor").size() == 1,
        "discover distinct IDs across metadata keys, component isolation and zero filtering");
    conf.set(id->amount_conf(), "3");check(ResourceUtils::parse_all_resource_requests(conf, "spark.executor")[0]->amount == 3, "last setting wins before parsing");
    for (const auto &bad : {" 2", "2 ", "2.0", "2147483648", "-2147483649"}) {
        conf.set(id->amount_conf(), bad);rejects([&] { ResourceUtils::parse_resource_request(conf, id); }, "For input string");
    }
    conf.set(id->amount_conf(), "+002");check(ResourceUtils::parse_resource_request(conf, id)->amount == 2, "raw Integer parser permits sign and leading zeros");
    conf.set(id->amount_conf(), "２");rejects([&] { ResourceUtils::parse_resource_request(conf, id); }, "Unicode integer parsing");
    conf.set(id->amount_conf(), "2").set("spark.executor.resource.fpga.amount", "0");
    auto positive = ResourceUtils::parse_all_resource_requests(conf, "spark.executor");
    check(positive.size() == 1 && positive.front()->amount == 2, "executor config parses then drops zero requests");
    conf.set(id->discovery_script_conf(), "").set(id->vendor_conf(), "vendor");
    auto original_request = ResourceUtils::parse_resource_request(conf, id);
    res::ResourceRequest equivalent(std::make_shared<ResourceID>("spark.executor", "gpu"), 2, "", "vendor");
    res::ResourceRequest absent_script(id, 2, std::nullopt, "vendor");
    check(original_request->id == id && original_request->discovery_script == "" &&
        original_request->equals(equivalent) && original_request->hash_code() == equivalent.hash_code() &&
        !original_request->equals(absent_script), "raw request preserves original ID, field equality and empty versus absent optional");
    conf.set(id->amount_conf(), "0.5");
    rejects([&] { ResourceUtils::parse_resource_requirements(conf, "spark.executor"); }, "Only tasks support fractional");
    conf.set(id->amount_conf(), "2147483648");
    rejects([&] { ResourceUtils::parse_all_resource_requests(conf, "spark.executor"); }, "For input string");
    check(ResourceUtils::parse_resource_requirements(conf, "spark.executor").front().amount == INT32_MAX,
        "requirement double narrowing saturates while raw request enforces Int32 parsing");
    conf.remove(id->amount_conf());
    try { ResourceUtils::parse_all_resource_requests(conf, "spark.executor");throw std::logic_error("expected missing amount"); }
    catch (const lemo::SparkException &error) { check(std::string(error.what()) == "You must specify an amount for gpu", "missing amount has original mechanism error category"); }
    lemo::SparkConf malformed(false);malformed.set("spark.executor.resource.orphan", "0");
    rejects([&] { ResourceUtils::parse_all_resource_requests(malformed, "spark.executor"); }, "amount config for resource: orphan");
    lemo::SparkConf empty_name(false);empty_name.set("spark.executor.resource..amount", "1");
    check(ResourceUtils::parse_all_resource_requests(empty_name, "spark.executor")[0]->id->resource_name.empty(), "source does not add empty-name policy here");
    lemo::SparkConf task_conf(false);res::TaskResourceRequests tasks;
    tasks.cpus(2).resource("before", 1);
    auto before = tasks.requests();
    task_conf.set("spark.task.resource.gpu.amount", "0.25").set("spark.task.resource.fpga.amount", "bad");
    rejects([&] { ResourceUtils::add_task_resource_requests(task_conf, tasks); }, "For input string");
    check(tasks.requests() == before, "all numeric parsing precedes caller mutation");
    task_conf.set("spark.task.resource.fpga.amount", "NaN").set("spark.task.resource.zero.amount", "-0.0");
    ResourceUtils::add_task_resource_requests(task_conf, tasks);
    check(tasks.requests().at("gpu")->amount == 0.25 && !tasks.requests().count("fpga") && !tasks.requests().count("zero"), "positive filtering after parse preserves fractions and drops NaN/zero");
    res::TaskResourceProfile configured(tasks.requests());
    Profile regular_configured({}, tasks.requests());
    check(configured.task_resources.at("gpu") == tasks.requests().at("gpu") && regular_configured.get_task_cpus() == 2,
        "parsed configuration feeds permanent profile with original request objects");
    task_conf.set("spark.task.resource.gpu.amount", "1.5");
    rejects([&] { ResourceUtils::add_task_resource_requests(task_conf, tasks); }, "resource amount");
    check(tasks.requests().at("gpu")->amount == 0.25, "failed request construction does not replace its previous value");
    for (const auto &entry : std::vector<std::pair<std::string, int32_t>>{{"0.1", 10}, {"0.11", 9}, {"0.51", 1}, {"0.9", 1}}) {
        task_conf.set("spark.task.resource.gpu.amount", entry.first);
        auto reqs = ResourceUtils::parse_resource_requirements(task_conf, "spark.task");
        check(reqs.size() == 1 && reqs[0] == res::ResourceRequirement{"gpu", 1, entry.second}, "source fractional address subdivisions");
    }
    task_conf.set("spark.task.resource.gpu.amount", "Infinity");
    rejects([&] { ResourceUtils::parse_resource_requirements(task_conf, "spark.task"); }, "amount Infinity must");
    lemo::SparkConf exec_conf(false);exec_conf.set("spark.executor.resource.gpu.amount", "1.5");
    rejects([&] { ResourceUtils::parse_resource_requirements(exec_conf, "spark.executor"); }, "Only tasks support fractional");
    exec_conf.set("spark.executor.resource.gpu.amount", "2147483648");
    check(ResourceUtils::parse_resource_requirements(exec_conf, "spark.executor")[0].amount == INT32_MAX, "Double narrowing saturates where parseAll integer input would reject");
    lemo::SparkConf upper(false);upper.set("SPARK.TASK.resource.gpu.amount", "0.5");
    check(ResourceUtils::parse_resource_requirements(upper, "SPARK.TASK")[0].num_parts == 2 && ResourceUtils::parse_resource_requirements(upper, "spark.task").empty(), "prefix matching is case sensitive but task classification ignores case");
    auto wrapped = ResourceUtils::executor_resource_request_to_requirement({std::make_shared<Executor>("gpu", int64_t(1) << 32)});
    check(wrapped[0] == res::ResourceRequirement{"gpu", 0, 1}, "executor Long to Int wraps rather than saturates");
    check(ResourceUtils::resources_meet_requirements({{"gpu", 2}}, {{"gpu", 2, 9}}) &&
        !ResourceUtils::resources_meet_requirements({}, {{"gpu", 1}}), "requirements use whole amount and absent free resource is zero");
    check(P::double_value(" +0x1.8p1D ") == 3 && P::double_value("1e2f") == 100 &&
        P::double_value("1.000000059604644775390625f") == 0x1.000001p0, "Java decimal/hex/suffix grammar, f does not round through float");
    check(P::double_value("1e9999") == std::numeric_limits<double>::infinity() &&
        std::signbit(P::double_value("-1e-9999")) && P::double_value("-1e-9999") == 0 &&
        P::double_value("0x0.0000000000001p-1022") == std::numeric_limits<double>::denorm_min(), "overflow/underflow/signed zero and smallest subnormal remain valid Java results");
    check(P::double_value("1.00000000000000011102230246251565404236316680908203125") == 1.0,
        "half ULP decimal ties to even");
    check(std::isnan(P::double_value("-NaN")) && !std::signbit(P::double_value("-NaN")), "Java NaN ignores sign");
    check(P::double_value(std::string(50000, '9')) == std::numeric_limits<double>::infinity(), "linear grammar scanner handles long valid input without recursive regex");
    for (const auto &bad : {"nan", "inf", "NaNd", "nan(payload)", "0x1", "1_0", "1junk", "0x1p", "1e", "."})
        rejects([&] { P::double_value(bad); }, "For input string");
    const int previous_round = std::fegetround();
    struct RestoreRounding {
        int mode;
        ~RestoreRounding() { std::fesetround(mode); }
    } restore_rounding{previous_round};
    check(std::fesetround(FE_DOWNWARD) == 0, "set isolated test rounding mode");
    bool refused = false;
    try { P::double_value("0.5"); } catch (const std::logic_error &) { refused = true; }
    check(std::fesetround(previous_round) == 0 && refused, "unsupported rounding explicitly refused and fixture restores environment");
}
void request_sets() {
    res::TaskResourceRequests task;
    res::ExecutorResourceRequests executor;
    check(&task.cpus(1).resource("gpu", 1) == &task, "task fluent methods return original container");
    check(&executor.cores(2).memory("4096").resource("gpu", 2, "myscript", "nvidia") == &executor,
        "executor fluent methods return original container");
    executor.memory_overhead("2048").pyspark_memory("1024").off_heap_memory("3072");
    Profile built(executor.requests(), task.requests());
    check(built.executor_resources.size() == 6 && built.task_resources.size() == 2 &&
        built.get_executor_cores() == 2 && built.get_executor_memory() == 4096 && built.get_task_cpus() == 1,
        "source request sets feed permanent ResourceProfile maps");
    auto initial = executor.requests();
    check(initial.at("memoryOverhead")->amount == 2048 && initial.at("pyspark.memory")->amount == 1024 &&
        initial.at("offHeap")->amount == 3072 && initial.at("gpu")->discovery_script == "myscript" &&
        initial.at("gpu")->vendor == "nvidia", "all builtin keys and custom metadata preserved");
    executor.memory("4g").memory_overhead("2000m").pyspark_memory("512000k").off_heap_memory("1g");
    auto changed = executor.requests();
    check(changed.at("memory")->amount == 4096 && changed.at("memoryOverhead")->amount == 2000 &&
        changed.at("pyspark.memory")->amount == 500 && changed.at("offHeap")->amount == 1024,
        "upstream four memory helper assertions and units");
    check(initial.at("offHeap")->amount == 3072 && built.executor_resources.at("offHeap") == initial.at("offHeap"),
        "prior snapshots and profile keep original request identity after replacement");
    auto memory_before_failure = changed.at("memory");
    for (const auto &bad : {"-1g", "1.5g", "9223372036854775807p", "1KiB", "1K"}) {
        rejects([&] { executor.memory(bad); }, std::string(bad) == "1K" ? "Unicode" :
            (std::string(bad) == "9223372036854775807p" ? "Conversion" : "Size must be specified"));
        check(executor.requests().at("memory") == memory_before_failure, "parse/overflow failure preserves previously published memory request");
    }
    auto original_gpu = task.requests().at("gpu");
    rejects([&] { task.resource("gpu", 1.5); }, "amount");
    check(task.requests().at("gpu") == original_gpu, "task validation failure precedes replacement");
    auto external = std::make_shared<Task>("fpga", 0.7);
    check(&task.add_request(external) == &task && task.requests().at("fpga") == external,
        "addRequest retains exact object without premature regular profile validation");
    rejects([&] { Profile invalid({}, task.requests()); }, "amount");
    lemo::resource::TaskResourceProfile task_only(task.requests());
    check(task_only.task_resources.at("fpga") == external, "task profile consumes full source request domain");
    auto prior_tasks = task.requests();
    rejects([&] { task.add_request({}); }, "null task resource request");
    check(task.requests() == prior_tasks, "null add refuses before mutation");
    task.cpus(-2);executor.cores(-3).resource("custom", -4);
    check(task.requests().at("cpus")->amount == -2 && executor.requests().at("cores")->amount == -3 &&
        executor.requests().at("custom")->amount == -4, "containers do not add positivity policy absent in pinned source");
    res::TaskResourceRequests concurrent;
    std::vector<std::future<void>> writers;
    for (int i = 0; i < 4; ++i) writers.push_back(std::async(std::launch::async, [&concurrent, i] {
        for (int j = 0; j < 32; ++j) {
            concurrent.resource("resource-" + std::to_string(i * 32 + j), 1);
            auto snapshot = concurrent.requests();
            for (const auto &entry : snapshot) check(entry.second && entry.first == entry.second->resource_name,
                "concurrent snapshot preserves complete request objects");
        }
    }));
    for (auto &thread : writers) thread.get();
    check(concurrent.requests().size() == 128, "concurrent updates to distinct source map keys are retained");
}
void metadata() {
    Executor original("gpu", 2, "discover", "vendor");
    Executor same("gpu", 2, "discover", "vendor");
    check(original.equals(same) && original.hash_code() == same.hash_code(), "executor field identity");
    check(!original.equals(Executor("gpu", 3, "discover", "vendor")), "executor amount participates");
    check(!original.equals(Executor("gpu", 2, "different", "vendor")), "discovery participates");
    check(!original.equals(Executor("gpu", 2, "discover", "other")), "vendor participates");
    check(!original.equals(DerivedExecutor("gpu", 2, "discover", "vendor")), "executor runtime class participates");
    check(Executor("", -3).amount == -3, "request does not add a positive amount constraint");
    Task fraction("gpu", 0.7);
    check(fraction.amount == 0.7 && fraction.equals(Task("gpu", 0.7)), "fraction remains original double");
    check(!fraction.equals(DerivedTask("gpu", 0.7)), "task runtime class participates");
    check(Task("gpu", -0.0).equals(Task("gpu", 0.0)) &&
        Task("gpu", -0.0).hash_code() == Task("gpu", 0.0).hash_code(), "signed zero equality/hash");
    check(Task("gpu", -2).amount == -2, "request leaves positivity to its actual consumer");
    check(std::isinf(Task("gpu", -std::numeric_limits<double>::infinity()).amount), "negative infinity satisfies source predicate");
    rejects([] { Task value("gpu", 1.5); }, "<= 1.0");
    rejects([] { Task value("gpu", std::numeric_limits<double>::infinity()); }, "<= 1.0");
    rejects([] { Task value("gpu", std::numeric_limits<double>::quiet_NaN()); }, "<= 1.0");
    Profile first({}, tasks(0.5));
    // The allocator is process-wide; other selected cases or repetitions may
    // already have consumed IDs. Check relative allocation below.
    rejects([] { Profile value({}, tasks(0.7)); }, "<= 0.5");
    Profile next({}, tasks(0.5));
    check(next.id() == first.id() + 1, "failed validation does not consume an id");
    check(!first.equals(next) && first.resources_equal(next) && first.hash_code() == next.hash_code(),
        "id affects equals, not resources_equal or hash; requests compare by value");
    next.set_resource_profile_id(first.id());
    check(first.equals(next), "reconstructed same id and resource values compare equal");
    res::TaskResourceProfile task_only(tasks(0.7));
    check(task_only.task_resources.at("gpu")->amount == 0.7, "TaskProfile bypasses only ordinary profile validation");
    res::TaskResourceProfile typed_same(tasks(0.5));
    typed_same.set_to_default_profile();
    check(!first.equals(typed_same) && !first.resources_equal(typed_same), "profile runtime class affects both equality forms");
    check(task_only.get_custom_executor_resources().empty(), "source null environment uses task-only profile executor resources");
    check(first.equals(first), "same original profile remains equal");
    rejects([] { Profile value({}, {{"gpu", {}}}); }, "null task request");
    Profile builtins({
        {"cores", std::make_shared<Executor>("cores", 4)},
        {"memory", std::make_shared<Executor>("memory", int64_t(1) << 40)},
        {"memoryOverhead", std::make_shared<Executor>("memoryOverhead", 512)},
        {"pyspark.memory", std::make_shared<Executor>("pyspark.memory", 1024)},
        {"offHeap", std::make_shared<Executor>("offHeap", 32)},
        {"gpu", std::make_shared<Executor>("cores", 2)}}, {
        {"cpus", std::make_shared<Task>("cpus", 2)},
        {"gpu", std::make_shared<Task>("cpus", 0.25)}});
    check(builtins.get_custom_executor_resources().size() == 1 &&
        builtins.get_custom_executor_resources().count("gpu"), "executor filtering uses map keys and five source builtins");
    check(builtins.get_custom_task_resources().size() == 1 && builtins.get_custom_task_resources().count("gpu"),
        "task filtering uses map key, not request.resource_name");
    check(builtins.get_executor_cores() == 4 && builtins.get_task_cpus() == 2 &&
        builtins.get_executor_memory() == (int64_t(1) << 40) && builtins.get_pyspark_memory() == 1024, "optional getters retain units and width");
    check(!first.get_executor_cores() && !first.get_task_cpus() && !first.get_executor_memory(), "absent metadata stays absent");
    check(builtins.get_scheduler_task_resource_amount("gpu") == 1 && builtins.get_scheduler_task_resource_amount("cpus") == 2,
        "scheduler whole-address amount differs from raw fraction");
    rejects([&] { builtins.get_scheduler_task_resource_amount("missing"); }, "doesn't exist");
    Profile narrowing({{"cores", std::make_shared<Executor>("cores", int64_t(1) << 32)}},
        {{"cpus", std::make_shared<Task>("cpus", 1e30)}});
    check(narrowing.get_executor_cores() == 0 && narrowing.get_task_cpus() == INT32_MAX,
        "long narrowing wraps, double narrowing saturates without native overflow");
    Profile negative({}, {{"cpus", std::make_shared<Task>("cpus", -1e30)}});
    check(negative.get_task_cpus() == INT32_MIN && negative.get_scheduler_task_resource_amount("cpus") == 1,
        "negative input preserves source getter versus scheduler distinction");
    std::vector<std::vector<int32_t>> ids(4);
    std::vector<std::future<void>> threads;
    for (size_t thread = 0; thread < ids.size(); ++thread) threads.push_back(std::async(std::launch::async, [&, thread] {
        for (int i = 0; i < 100; ++i) ids[thread].push_back(Profile({}, {}).id());
    }));
    for (auto &thread : threads) thread.get();
    std::set<int32_t> unique;
    for (const auto &values : ids) unique.insert(values.begin(), values.end());
    check(unique.size() == 400, "profile id allocation is shared and atomic");
}
class Manager final : public res::ResourceProfileManager {
public:
    Manager() : ResourceProfileManager(UninitializedForTest{}) {}
    std::vector<Profile::Ptr> registrations;
    std::function<void(const Profile::Ptr &)> observe;
    bool fail = false;
    void add_resource_profile(const Profile::Ptr &profile) override {
        if (observe) observe(profile);
        registrations.push_back(profile);
        if (fail) throw std::runtime_error("manager rejected profile");
    }
};
class Context final : public lemo::test::RDDProvenanceContext {
public:
    int32_t next = 0;
    mutable size_t manager_reads = 0;
    bool connected = true;
    std::shared_ptr<Manager> manager = std::make_shared<Manager>();
    int32_t new_rdd_id() override { return next++; }
    std::shared_ptr<res::ResourceProfileManager> resource_profile_manager() const override {
        ++manager_reads;
        if (!connected) return SparkContext::resource_profile_manager();
        return manager;
    }
};
class Input final : public lemo::rdd::RDD<int> {
public:
    explicit Input(std::shared_ptr<Context> context) : RDD(std::move(context), {}) {}
    IteratorPtr compute(const lemo::rdd::Partition &, lemo::TaskContext &) const override {
        throw std::logic_error("metadata fixture does not compute");
    }
protected:
    Partitions get_partitions() const override { return {}; }
};
void rdd_association() {
    auto context = std::make_shared<Context>();
    auto input = std::make_shared<Input>(context);
    check(!input->get_resource_profile(), "RDD starts without explicit profile");
    auto first = std::make_shared<Profile>(Profile::ExecutorRequests{}, tasks(0.5));
    std::weak_ptr<lemo::rdd::RDDNode> weak_input = input;
    context->manager->observe = [weak_input](const Profile::Ptr &profile) {
        check(weak_input.lock()->get_resource_profile() == profile, "manager observes original profile already published on RDD");
    };
    lemo::rdd::RDD<int> &typed = input->with_resources(first);
    check(&typed == input.get() && input->get_resource_profile() == first &&
        context->manager->registrations.back() == first, "fluent source RDD and manager retain original objects");
    auto second = std::make_shared<Profile>(Profile::ExecutorRequests{}, tasks(0.25));
    context->manager->fail = true;
    rejects([&] { input->with_resources(second); }, "manager rejected");
    check(input->get_resource_profile() == second && context->manager->registrations.back() == second,
        "manager failure does not roll back original RDD assignment");
    const auto calls = context->manager->registrations.size();
    const auto reads = context->manager_reads;
    rejects([&] { input->with_resources({}); }, "no ResourceProfile");
    check(!input->get_resource_profile() && context->manager_reads == reads + 1 &&
        context->manager->registrations.size() == calls, "null clears RDD then evaluates manager before refusing absent argument");
    context->connected = false;
    rejects([&] { input->with_resources(first); }, "manager is not connected");
    check(input->get_resource_profile() == first, "missing provider also preserves published profile; no fake admission");
    context->manager->observe = {};
    input.reset();
    check(weak_input.expired(), "registration fixture does not retain RDD graph");
}
}

TEST(ResourceProfile, Metadata) {
    metadata();
}

TEST(ResourceProfile, ResourceConfiguration) {
    resource_configuration();
}

TEST(ResourceProfile, RequestSets) {
    request_sets();
}

TEST(ResourceProfile, DefaultProfiles) {
    default_profiles();
}

TEST(ResourceProfile, ResourceSlots) {
    resource_slots();
}

TEST(ResourceProfile, RddAssociation) {
    rdd_association();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
