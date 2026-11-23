#include "cspark/sql/internal/read_only_sql_conf.hpp"
#include "cspark/catalyst/sql_conf_helper.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <thread>
namespace {
using namespace cspark::sql::internal;
namespace c = cspark::internal::config;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F &&action, const char *message) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error(std::string("missing rejection: ") + message);
}
class Context final : public cspark::TaskContextImpl {
public:
    explicit Context(std::shared_ptr<cspark::LocalProperties> properties)
        : TaskContextImpl(1, 0, 2, 3, 0, 4, {}, std::move(properties), {}, {}, 1) {}
    std::optional<std::string> get_local_property(const std::string &key) const override {
        ++lookups;
        return TaskContextImpl::get_local_property(key);
    }
    mutable int lookups = 0;
};
// Explicit host fixture; not a production session or scheduler implementation.
class Runtime final : public SQLConfRuntime {
public:
    bool is_scheduler_event_loop_thread() const override { ++probes; return scheduler; }
    bool is_testing() const override { ++testing_probes; return testing; }
    bool scheduler = false, testing = true;
    mutable int probes = 0, testing_probes = 0;
};
class Helper final : public cspark::catalyst::SQLConfHelper {
public:
    using SQLConfHelper::with_sql_conf;
};
void task_contracts() {
    rejects([] { SQLConf::get(); }, "observation host unavailable");
    auto entry = SQLConf::build_conf("spark.sql.scope.number")->int_conf().create_with_default(13);
    auto properties = std::make_shared<cspark::LocalProperties>();
    properties->set_property(entry->key, "7");
    properties->set_property("empty", "");
    auto context = std::make_shared<Context>(properties);
    std::weak_ptr<Context> weak = context;
    cspark::TaskContext::set_task_context(context.get());
    auto first = SQLConf::get(), second = SQLConf::get();
    check(first != second && dynamic_cast<ReadOnlySQLConf *>(first.get()), "each unscoped Task get creates a ReadOnlySQLConf");
    check(first->get_conf_string(entry->key) == "7" && context->lookups == 0, "raw settings read observes captured property object directly");
    check(first->get_conf(*entry) == 7 && context->lookups > 0, "typed reader calls actual virtual TaskContext provider");
    properties->set_property(entry->key, "${spark.sql.scope.ref}");
    properties->set_property("spark.sql.scope.ref", "9");
    check(first->get_conf(*entry) == 9 && second->get_conf(*entry) == 9, "two wrappers observe same live properties and substitution");
    const auto saved = first->get_all_confs();
    properties->set_property("spark.sql.scope.ref", "11");
    check(first->get_conf(*entry) == 11 && saved.at("spark.sql.scope.ref") == "9", "snapshot is owned while reader stays live");
    check(first->contains("empty") && first->get_conf_string("empty") == "", "empty string retains presence");
    rejects([&] { first->set_conf_string("x", "y"); }, "cannot mutate");
    rejects([&] { first->set_conf(*entry, int32_t(8)); }, "cannot mutate");
    rejects([&] { first->unset_conf(*entry); }, "cannot mutate");
    rejects([&] { first->clear(); }, "cannot mutate");
    rejects([&] { first->clone(); }, "cannot clone or copy");
    rejects([&] { first->copy({}); }, "cannot clone or copy");
    auto scoped = std::make_shared<SQLConf>();
    SQLConf::with_existing_conf(scoped, [&] {
        check(SQLConf::get() == scoped, "existing query conf precedes Task properties");
        SQLConf::with_existing_conf(nullptr, [&] { check(dynamic_cast<ReadOnlySQLConf *>(SQLConf::get().get()), "null existing scope clears override"); });
        check(SQLConf::get() == scoped, "nested null scope restores outer identity");
    });
    cspark::TaskContext::unset();
    context.reset(); second.reset();
    check(!weak.expired() && first->get_conf(*entry) == 11, "retained provider keeps original TaskContext alive after TLS exits");
    first.reset();
    check(weak.expired(), "last wrapper releases TaskContext without cycle");
    Context unowned(properties);
    cspark::TaskContext::set_task_context(&unowned);
    rejects([] { SQLConf::get(); }, "shared ownership");
    SQLConf::with_existing_conf(scoped, [&] { check(SQLConf::get() == scoped, "existing scope does not demand Task ownership when no wrapper is needed"); });
    cspark::TaskContext::unset();
}
void readonly_batch_monitor() {
    struct Probe {
        std::mutex mutex;
        std::condition_variable changed;
        bool entered = false, writer_ready = false, finished = false, completed_during_validation = false;
        std::string observed;
    };
    auto probe = std::make_shared<Probe>();
    auto properties = std::make_shared<cspark::LocalProperties>();
    properties->set_property("held", "before");
    auto entry = SQLConf::build_conf("spark.sql.scope.batch-monitor")->int_conf().transform([properties, probe](int32_t value) {
        probe->observed = properties->get_property("held").value(); // Same-thread monitor reentry.
        std::unique_lock<std::mutex> lock(probe->mutex);
        probe->entered = true; probe->changed.notify_all();
        probe->changed.wait(lock, [&] { return probe->writer_ready; });
        probe->completed_during_validation = probe->changed.wait_for(lock, std::chrono::milliseconds(50), [&] { return probe->finished; });
        return value;
    }).create_optional();
    auto context = std::make_shared<Context>(properties);
    ReadOnlySQLConf conf(context);
    conf.set_conf(SQLConf::Entries{}); // Source empty batch has no mutation to reject.
    std::thread writer([probe, properties] {
        {
            std::unique_lock<std::mutex> lock(probe->mutex);
            probe->changed.wait(lock, [&] { return probe->entered; });
            probe->writer_ready = true; probe->changed.notify_all();
        }
        properties->set_property("held", "after");
        std::lock_guard<std::mutex> lock(probe->mutex);
        probe->finished = true; probe->changed.notify_all();
    });
    std::exception_ptr error;
    try { conf.set_conf(SQLConf::Entries{{entry->key, "1"}}); } catch (...) { error = std::current_exception(); }
    writer.join();
    check(error && !probe->completed_during_validation && probe->observed == "before" &&
        properties->get_property("held") == "after", "readonly batch converter holds the actual Task properties monitor until rejection");
    rejects([&] { std::rethrow_exception(error); }, "cannot mutate");
}
void scope_and_host_contracts(const std::shared_ptr<Runtime> &runtime) {
    SQLConf::set_runtime(runtime);
    const auto fallback = SQLConf::get_fallback_conf();
    check(SQLConf::get() == fallback && runtime->testing_probes == 0, "ordinary thread reads fallback without testing probe");
    auto outer = std::make_shared<SQLConf>(), inner = std::make_shared<SQLConf>();
    check(SQLConf::with_existing_conf(outer, [&] {
        check(SQLConf::get() == outer, "outer existing scope");
        rejects([&] { SQLConf::with_existing_conf(inner, [&] { check(SQLConf::get() == inner, "inner scope"); throw std::runtime_error("body"); }); }, "body");
        check(SQLConf::get() == outer, "exception restores outer existing scope");
        return 42;
    }) == 42 && SQLConf::get() == fallback, "value-return scope restores fallback");
    fallback->set_conf_string("thread", "main");
    std::exception_ptr thread_error;
    std::thread thread([&] {
        try {
            // No shared Runtime mutation in worker; dynamic get is serialized here by join.
            check(SQLConf::get_fallback_conf() != fallback, "thread fallback identity isolated");
            SQLConf::get_fallback_conf()->set_conf_string("thread", "child");
            check(SQLConf::get()->get_conf_string("thread") == "child", "child sees its fallback");
        } catch (...) { thread_error = std::current_exception(); }
    }); thread.join();
    if (thread_error) std::rethrow_exception(thread_error);
    check(fallback->get_conf_string("thread") == "main", "thread mutation does not leak");
    bool stopped = false;
    SQLConf::set_sql_conf_getter([&] { return stopped ? SQLConf::get_fallback_conf() : outer; });
    check(SQLConf::get() == outer, "dynamic host getter consumes active query identity");
    stopped = true;
    check(SQLConf::get() == fallback, "host getter observes stop rather than caching old session");
    runtime->scheduler = true;
    rejects([] { SQLConf::get(); }, "without existing scope");
    const auto calls = runtime->testing_probes;
    SQLConf::with_existing_conf(inner, [&] { check(SQLConf::get() == inner, "scheduler explicit existing scope"); });
    check(runtime->testing_probes == calls, "scheduler existing scope precedes testing lookup");
    runtime->testing = false;
    check(SQLConf::get() == fallback, "source production scheduler path uses getter");
    runtime->scheduler = false;
    SQLConf::set_sql_conf_getter([&] {
        SQLConf::set_sql_conf_getter([] { return SQLConf::get_fallback_conf(); });
        return outer;
    });
    check(SQLConf::get() == outer && SQLConf::get() == fallback, "getter can republish outside publication lock");
    auto release = std::shared_ptr<int>(new int(0), [](int *value) {
        delete value;
        SQLConf::set_sql_conf_getter([] { return SQLConf::get_fallback_conf(); });
    });
    SQLConf::set_sql_conf_getter([release, outer] { return outer; }); release.reset();
    SQLConf::set_sql_conf_getter([] { return SQLConf::get_fallback_conf(); });
    check(SQLConf::get() == fallback, "old getter capture destruction can reenter publication without deadlock");
}
class OverrideHelper final : public cspark::catalyst::SQLConfHelper {
public:
    using SQLConfHelper::with_sql_conf;
    SQLConf::Ptr alternate = std::make_shared<SQLConf>();
    SQLConf::Ptr conf() const override { return alternate; }
};
class RestoreFailure final : public SQLConf {
public:
    bool fail = false;
    int attempts = 0;
protected:
    void set_conf_with_check(const std::string &key, const std::string &value) override {
        if (fail && key == "restore" && value == "old") { ++attempts; throw std::runtime_error("restore-failure"); }
        SQLConf::set_conf_with_check(key, value);
    }
};
void helper_contracts() {
    Helper helper;
    auto conf = std::make_shared<SQLConf>();
    auto stat = SQLConf::build_static_conf("spark.sql.scope.static")->string_conf().create_with_default("default");
    conf->set_conf_string("old", "before");
    SQLConf::with_existing_conf(conf, [&] {
        OverrideHelper overridden;
        overridden.with_sql_conf({{"old", "global-only"}}, [&] {
            check(overridden.conf() == overridden.alternate && !overridden.alternate->contains("old") &&
                conf->get_conf_string("old") == "global-only", "source withSQLConf uses SQLConf.get directly despite conf accessor override");
        });
        auto result = helper.with_sql_conf({{"old", "first"}, {"new", "temporary"}, {"old", "second"}}, [&] {
            check(helper.conf() == conf && conf->get_conf_string("old") == "second", "helper dynamic conf and ordered duplicate setup");
            return std::make_unique<int>(7);
        });
        check(*result == 7 && conf->get_conf_string("old") == "before" && !conf->contains("new"), "helper preserves return ownership and restores explicit presence");
        rejects([&] { helper.with_sql_conf({{"old", "during"}}, [] { throw std::runtime_error("helper-body"); }); }, "helper-body");
        check(conf->get_conf_string("old") == "before", "helper restores after body exception");
        bool called = false;
        try { helper.with_sql_conf({{"old", "retained"}, {stat->key, "bad"}}, [&] { called = true; }); }
        catch (const cspark::catalyst::AnalysisException &error) {
            check(error.condition == "_LEGACY_ERROR_TEMP_3050" && error.parameters.at("k") == stat->key, "static helper error retains source condition and key");
        }
        check(!called && conf->get_conf_string("old") == "retained" && !conf->contains(stat->key), "source setup failure is outside finally; earlier writes remain");
    });
    auto failing = std::make_shared<RestoreFailure>(); failing->set_conf_string("restore", "old");
    SQLConf::with_existing_conf(failing, [&] {
        rejects([&] { helper.with_sql_conf({{"restore", "new"}}, [&] { failing->fail = true; throw std::runtime_error("body-failure"); }); }, "restore-failure");
        check(failing->attempts == 1, "throwing finally runs once and replaces pending body exception");
    });
    SQLConf::set_sql_conf_getter([] { return SQLConf::Ptr{}; });
    rejects([&] { helper.with_sql_conf({}, [] {}); }, "null SQLConf");
    SQLConf::set_sql_conf_getter([] { return SQLConf::get_fallback_conf(); });
}
}
int main() {
    try { task_contracts(); readonly_batch_monitor(); scope_and_host_contracts(std::make_shared<Runtime>()); helper_contracts(); }
    catch (const std::exception &error) { cspark::TaskContext::unset(); std::cerr << error.what() << '\n'; return 1; }
    return 0;
}
