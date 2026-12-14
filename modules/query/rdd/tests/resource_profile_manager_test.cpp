#include "gtest_runner.hpp"
#include "context_fixture.hpp"
#include "lemo/rdd/resource_profile_manager.hpp"
#include "lemo/rdd/rdd.hpp"
#include "lemo/configuration/spark_env_utils.hpp"
#include "lemo/configuration/spark_exception.hpp"
#include <array>
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <cstdlib>
#include <functional>
#include <iostream>
#include <thread>
#include <vector>
namespace {
namespace r = lemo::resource;
using Profile = r::ResourceProfile;
using Manager = r::ResourceProfileManager;
using Executor = r::ExecutorResourceRequest;
using Task = r::TaskResourceRequest;
using Event = lemo::scheduler::SparkListenerEvent;
using Added = lemo::scheduler::SparkListenerResourceProfileAdded;
using System = lemo::internal::config::SystemProvider;
void check(bool value, const char *text) { if (!value) throw std::runtime_error(text); }
template<class F> void rejects(F fn, const std::string &part) {
    try { fn(); } catch (const std::exception &error) { if (std::string(error.what()).find(part) != std::string::npos) return; throw; }
    throw std::runtime_error("expected manager refusal: " + part);
}
class ScopedTestingEnvironment {
public:
    explicit ScopedTestingEnvironment(const char *value) {
        if (const char *old = std::getenv("SPARK_TESTING")) original_ = old;
        check((value ? setenv("SPARK_TESTING", value, 1) : unsetenv("SPARK_TESTING")) == 0, "set test process environment");
    }
    ~ScopedTestingEnvironment() { if (original_) setenv("SPARK_TESTING", original_->c_str(), 1);else unsetenv("SPARK_TESTING"); }
private:
    std::optional<std::string> original_;
};
class Bus : public lemo::scheduler::LiveListenerBus {
public:
    explicit Bus(std::shared_ptr<lemo::SparkConf> conf) : LiveListenerBus(std::move(conf)) {}
    std::atomic<int> calls{0};
    bool fail = false;
    std::function<void(Event::Ptr)> observe;
    void post(Event::Ptr event) override {
        ++calls;
        auto callback = observe;
        if (callback) callback(event);
        if (fail) throw std::runtime_error("post failed");
        std::lock_guard<std::mutex> lock(mutex_);
        events_.push_back(std::move(event));
    }
    std::vector<Event::Ptr> events() const { std::lock_guard<std::mutex> lock(mutex_);return events_; }
private:
    mutable std::mutex mutex_;
    std::vector<Event::Ptr> events_;
};
System production() { return System([](const std::string &) { return std::optional<std::string>{}; }); }
System testing() { return System([](const std::string &key) { return key == "spark.testing" ? std::optional<std::string>("false") : std::nullopt; }); }
std::shared_ptr<lemo::SparkConf> conf_for(const std::string &master, bool dynamic = false) {
    auto conf = std::make_shared<lemo::SparkConf>(false);
    conf->set_master(master).set("spark.executor.memory", "1g").set("spark.executor.cores", "4").set("spark.dynamicAllocation.enabled", dynamic ? "true" : "false");
    return conf;
}
Profile::Ptr profile(int cores = 2) {
    return std::make_shared<Profile>(Profile::ExecutorRequests{{"cores", std::make_shared<Executor>("cores", cores)}},
        Profile::TaskRequests{{"cpus", std::make_shared<Task>("cpus", 1)}});
}
void testing_identity() {
    System missing;
    { ScopedTestingEnvironment present("");check(lemo::util::SparkEnvUtils::is_testing(missing), "empty environment value is present and avoids unbound system provider"); }
    { ScopedTestingEnvironment present("false");check(lemo::util::SparkEnvUtils::is_testing(missing), "environment false is still present"); }
    rejects([&] { lemo::util::SparkEnvUtils::is_testing(missing); }, "not connected");
    check(!lemo::util::SparkEnvUtils::is_testing(production()) && lemo::util::SparkEnvUtils::is_testing(testing()),
        "process property presence is distinct from boolean parsing");
    { auto unbound_conf = conf_for("yarn");auto unbound_bus = std::make_shared<Bus>(unbound_conf);
      rejects([&] { Manager unbound(unbound_conf, unbound_bus); }, "not connected");
      check(unbound_bus->calls == 0, "unbound process-property source fails before default registration"); }
    auto conf = conf_for("local");conf->set("spark.testing", "true");
    Profile::clear_default_profile();auto bus = std::make_shared<Bus>(conf);Manager manager(conf, bus, production());
    rejects([&] { manager.is_supported(*profile()); }, "ResourceProfiles are only supported");
    check(manager.default_resource_profile()->id() == 0, "query SparkConf testing setting does not bypass process identity gate");
}
void supported_modes() {
    for (const auto &mode : {"yarn", "k8s://foo", "spark://foo", "local-cluster[1,4,1024]"}) {
        for (bool dynamic : {false, true}) {
            Profile::clear_default_profile();auto conf = conf_for(mode, dynamic);auto bus = std::make_shared<Bus>(conf);
            Manager manager(conf, bus, production());auto plain = profile();
            auto task = std::make_shared<r::TaskResourceProfile>(Profile::TaskRequests{{"gpu", std::make_shared<Task>("gpu", 1)}});
            check(manager.is_supported(*manager.default_resource_profile()) && manager.is_supported(*task), "source supported clusters/default/task modes");
            if (dynamic) check(manager.is_supported(*plain), "dynamic cluster accepts regular profile");
            else rejects([&] { manager.is_supported(*plain); }, "dynamic allocation enabled");
        }
    }
    for (const auto &mode : {"local", "local[2]", "YARN", "k8s", "K8S://foo", "unknown"}) {
        Profile::clear_default_profile();auto conf = conf_for(mode, true);auto bus = std::make_shared<Bus>(conf);
        Manager manager(conf, bus, production());
        rejects([&] { manager.is_supported(*profile()); }, "ResourceProfiles are only supported");
    }
    Profile::clear_default_profile();auto conf = conf_for("local");auto bus = std::make_shared<Bus>(conf);
    Manager relaxed(conf, bus, testing());check(relaxed.is_supported(*profile()), "source unit-test bypass with optional process property present");
    conf->set("spark.testing.resourceProfileManager", "true");
    Manager strict(conf, bus, testing());rejects([&] { strict.is_supported(*profile()); }, "ResourceProfiles are only supported");
    auto task = std::make_shared<r::TaskResourceProfile>(Profile::TaskRequests{});
    rejects([&] { strict.is_supported(*task); }, "TaskResourceProfiles are only supported");
    conf->set_master("yarn").set("spark.testing.resourceProfileManager", "false");
    rejects([&] { strict.is_supported(*profile()); }, "ResourceProfiles are only supported");
    check(relaxed.is_supported(*profile()), "manager constructor snapshots mode/testing flags");
}
class BlockingProfile : public Profile {
public:
    BlockingProfile() : Profile({}, {}) {}
    ExecutorRequests get_custom_executor_resources() const override {
        std::unique_lock<std::mutex> lock(mutex);
        entered = true;condition.notify_all();
        condition.wait(lock, [&] { return released; });
        return {};
    }
    mutable std::mutex mutex;
    mutable std::condition_variable condition;
    mutable bool entered = false, released = false;
};
class EqualityExecutor : public Executor {
public:
    using Executor::Executor;
    std::function<void()> observe;
    bool equals(const Executor &other) const override {
        if (observe) observe();
        return Executor::equals(other);
    }
};
void registration_and_failure() {
    Profile::clear_default_profile();auto conf = conf_for("yarn", true);auto bus = std::make_shared<Bus>(conf);
    Manager manager(conf, bus, production());
    auto default_profile = manager.default_resource_profile();
    check(manager.resource_profile_from_id(0) == default_profile && bus->calls == 1, "construction really registers and posts default");
    auto event = std::dynamic_pointer_cast<const Added>(bus->events().front());
    check(event && event->resource_profile == default_profile && event->log_event(), "event carries original profile and source log flag");
    rejects([&] { manager.resource_profile_from_id(-999); }, "ResourceProfileId -999 not found!");
    auto original = profile();manager.add_resource_profile(original);const int before = bus->calls;
    auto same_id = profile(3);same_id->set_resource_profile_id(original->id());
    manager.add_resource_profile(same_id);
    check(manager.resource_profile_from_id(original->id()) == original && bus->calls == before, "same ID never overwrites original or reposts");
    auto equivalent = profile();check(manager.get_equivalent_profile(*equivalent) == original, "equivalent ignores id and returns registered object");
    manager.add_resource_profile(equivalent);
    check(manager.resource_profile_from_id(equivalent->id()) == equivalent && bus->calls == before + 1, "add does not auto-deduplicate equal profiles with different ids");
    auto bad = std::make_shared<Profile>(Profile::ExecutorRequests{}, Profile::TaskRequests{{"gpu", std::make_shared<Task>("gpu", 1)}});
    const int calls_before_bad = bus->calls;
    rejects([&] { manager.add_resource_profile(bad); }, "No executor resource configs");
    check(manager.resource_profile_from_id(bad->id()) == bad && bus->calls == calls_before_bad, "limiting failure retains inserted object and does not post");
    manager.add_resource_profile(bad);check(bus->calls == calls_before_bad, "duplicate failed insertion does not retry limiting");
    auto post_failure = profile(3);bus->fail = true;
    rejects([&] { manager.add_resource_profile(post_failure); }, "post failed");
    bus->fail = false;const int calls_after_post_failure = bus->calls;
    check(manager.resource_profile_from_id(post_failure->id()) == post_failure, "post failure retains original index");
    manager.add_resource_profile(post_failure);check(bus->calls == calls_after_post_failure, "duplicate does not retry failed post");
    auto reentrant = profile(7);
    bus->observe = [&](Event::Ptr raw) {
        auto added = std::dynamic_pointer_cast<const Added>(raw);check(bool(added), "resource added event kind");
        check(manager.resource_profile_from_id(added->resource_profile->id()) == added->resource_profile && manager.get_equivalent_profile(*added->resource_profile),
            "post executes outside write lock and can inspect index");
    };
    manager.add_resource_profile(reentrant);bus->observe = {};
    auto request = std::make_shared<EqualityExecutor>("gpu", 1);
    auto callback_profile = std::make_shared<Profile>(Profile::ExecutorRequests{{"gpu", request}}, Profile::TaskRequests{});
    manager.add_resource_profile(callback_profile);
    auto comparison_request = std::make_shared<EqualityExecutor>("gpu", 1);
    Profile comparison(Profile::ExecutorRequests{{"gpu", comparison_request}}, Profile::TaskRequests{});
    int equality_reads = 0;
    request->observe = [&] {
        check(manager.resource_profile_from_id(callback_profile->id()) == callback_profile,
            "source resource equality can reenter a read query while equivalent search holds read lock");
        ++equality_reads;
    };
    check(manager.get_equivalent_profile(comparison) == callback_profile && equality_reads > 0, "reentrant source read semantics");
    request->observe = [] { throw std::runtime_error("equality failed"); };
    rejects([&] { manager.get_equivalent_profile(comparison); }, "equality failed");
    request->observe = {};
    manager.add_resource_profile(profile(8));
    auto pending = std::make_shared<BlockingProfile>();std::exception_ptr failure;
    std::thread writer([&] { try { manager.add_resource_profile(pending); } catch (...) { failure = std::current_exception(); } });
    struct ReleaseWriter {
        std::shared_ptr<BlockingProfile> profile;
        std::thread &thread;
        ~ReleaseWriter() {
            { std::lock_guard<std::mutex> lock(profile->mutex);profile->released = true;profile->condition.notify_all(); }
            if (thread.joinable()) thread.join();
        }
    } release_writer{pending, writer};
    {
        std::unique_lock<std::mutex> lock(pending->mutex);
        check(pending->condition.wait_for(lock, std::chrono::seconds(2), [&] { return pending->entered; }),
            "resource limiting callback did not enter before deadline");
    }
    check(manager.resource_profile_from_id(pending->id()) == pending, "index visible while outside-lock limiting is still pending");
    { std::lock_guard<std::mutex> lock(pending->mutex);pending->released = true;pending->condition.notify_all(); }
    writer.join();if (failure) std::rethrow_exception(failure);
    auto racing = profile(11);const int calls_before_race = bus->calls;std::vector<std::thread> writers;
    std::array<std::exception_ptr, 12> failures{};
    struct JoinWriters {
        std::vector<std::thread> &threads;
        ~JoinWriters() { for (auto &thread : threads) if (thread.joinable()) thread.join(); }
    } join_writers{writers};
    for (size_t i = 0; i < failures.size(); ++i) writers.emplace_back([&, i] {
        try { manager.add_resource_profile(racing); } catch (...) { failures[i] = std::current_exception(); }
    });
    for (auto &thread : writers) thread.join();
    for (const auto &error : failures) if (error) std::rethrow_exception(error);
    check(bus->calls == calls_before_race + 1, "one source post for concurrent same-ID adds");
    rejects([&] { manager.can_be_scheduled(racing->id(), -1); }, "valid resource profile id");
    check(manager.can_be_scheduled(racing->id(), racing->id()) && !manager.can_be_scheduled(racing->id(), original->id()), "dynamic profiles require same registered ID");
    rejects([&] { manager.add_resource_profile({}); }, "null resource profile");
}
void sequential_equivalence() {
    Profile::clear_default_profile();auto conf = conf_for("");auto bus = std::make_shared<Bus>(conf);Manager manager(conf, bus, testing());
    Profile::Ptr retained;
    for (int i = 1; i <= 1000; ++i) {
        auto value = std::make_shared<Profile>(Profile::ExecutorRequests{{"cores", std::make_shared<Executor>("cores", i)}, {"memory", std::make_shared<Executor>("memory", 4096)},
            {"memoryOverhead", std::make_shared<Executor>("memoryOverhead", 2000)}}, Profile::TaskRequests{{"cpus", std::make_shared<Task>("cpus", i)}});
        manager.add_resource_profile(value);if (i == 500) retained = value;
    }
    Profile same(retained->executor_resources, retained->task_resources);check(manager.get_equivalent_profile(same) == retained, "source thousand-profile equivalent lookup");
    Profile different({}, {});check(!manager.get_equivalent_profile(different), "unmatched resources not default fallback");
    auto task_a = std::make_shared<r::TaskResourceProfile>(Profile::TaskRequests{});
    auto task_b = std::make_shared<r::TaskResourceProfile>(Profile::TaskRequests{});
    manager.add_resource_profile(task_a);manager.add_resource_profile(task_b);
    check(manager.can_be_scheduled(task_a->id(), task_b->id()), "source static task-only scheduling accepts non-default registered executor ID");
}
class Context : public lemo::test::RDDProvenanceContext {
public:
    std::shared_ptr<Manager> manager;
    int32_t new_rdd_id() override { return next_++; }
    std::shared_ptr<Manager> resource_profile_manager() const override { return manager; }
private:
    int32_t next_ = 0;
};
class Input : public lemo::rdd::RDD<int> {
public:
    explicit Input(std::shared_ptr<Context> context) : RDD(std::move(context), {}) {}
    IteratorPtr compute(const lemo::rdd::Partition &, lemo::TaskContext &) const override { throw std::logic_error("metadata fixture does not compute"); }
protected:
    Partitions get_partitions() const override { return {}; }
};
void actual_rdd_consumer() {
    Profile::clear_default_profile();auto conf = conf_for("yarn", true);auto bus = std::make_shared<Bus>(conf);
    auto context = std::make_shared<Context>();context->manager = std::make_shared<Manager>(conf, bus, production());
    auto input = std::make_shared<Input>(context);auto requested = profile();input->with_resources(requested);
    check(input->get_resource_profile() == requested && context->manager->resource_profile_from_id(requested->id()) == requested,
        "permanent RDD calls real native manager with original resource object");
    auto invalid = std::make_shared<Profile>(Profile::ExecutorRequests{}, Profile::TaskRequests{{"gpu", std::make_shared<Task>("gpu", 1)}});
    rejects([&] { input->with_resources(invalid); }, "No executor resource configs");
    check(input->get_resource_profile() == invalid && context->manager->resource_profile_from_id(invalid->id()) == invalid,
        "RDD field and manager index remain published on downstream limiting failure");
}
}

TEST(ResourceProfileManager, TestingIdentity) {
    ScopedTestingEnvironment controlled(nullptr);
    struct Clear { ~Clear() { Profile::clear_default_profile(); } } clear;
    testing_identity();
}

TEST(ResourceProfileManager, SupportedModes) {
    ScopedTestingEnvironment controlled(nullptr);
    struct Clear { ~Clear() { Profile::clear_default_profile(); } } clear;
    supported_modes();
}

TEST(ResourceProfileManager, RegistrationAndFailure) {
    ScopedTestingEnvironment controlled(nullptr);
    struct Clear { ~Clear() { Profile::clear_default_profile(); } } clear;
    registration_and_failure();
}

TEST(ResourceProfileManager, SequentialEquivalence) {
    ScopedTestingEnvironment controlled(nullptr);
    struct Clear { ~Clear() { Profile::clear_default_profile(); } } clear;
    sequential_equivalence();
}

TEST(ResourceProfileManager, ActualRddConsumer) {
    ScopedTestingEnvironment controlled(nullptr);
    struct Clear { ~Clear() { Profile::clear_default_profile(); } } clear;
    actual_rdd_consumer();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
