#include "gtest_runner.hpp"
#include "lemo/sql/internal/read_only_sql_conf.hpp"
#include "lemo/catalyst/sql_conf_helper.hpp"
#include "lemo/catalyst/rules/rule_executor.hpp"
#include "lemo/sql/internal/sql_conf_module.hpp"
#include <atomic>
#include <chrono>
#include <condition_variable>
#include <iostream>
#include <thread>
#include <type_traits>
namespace {
using namespace lemo::sql::internal;
namespace c = lemo::internal::config;
void check(bool value, const char *message) { if (!value) throw std::runtime_error(message); }
template<class F> void rejects(F &&action, const char *message) {
    try { action(); } catch (const std::exception &error) {
        if (std::string(error.what()).find(message) != std::string::npos) return;
        throw;
    }
    throw std::runtime_error(std::string("missing rejection: ") + message);
}
class Context final : public lemo::TaskContextImpl {
public:
    explicit Context(std::shared_ptr<lemo::LocalProperties> properties)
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
struct ResetGetter {
    ~ResetGetter() { SQLConf::set_sql_conf_getter([] { return SQLConf::get_fallback_conf(); }); }
};
class Helper final : public lemo::catalyst::SQLConfHelper {
public:
    using SQLConfHelper::with_sql_conf;
};
void task_contracts() {
    check(!SQLConf::testing_mode(), "missing host is an unknown testing fact, not false");
    rejects([] { SQLConf::get(); }, "observation host unavailable");
    // The executable fixture initializes the module without a host.
    // Its full-validation default must stay unverified for this process.
    auto unhosted = std::make_shared<SQLConf>();
    const auto &fields = SQLConfModule::get();
    rejects([&] { unhosted->get_conf(*fields.plan_change_validation); }, "testing host at SQLConf module initialization");
    rejects([&] { lemo::catalyst::rule_executor_settings_from_sql_conf(unhosted); }, "observation host unavailable");
    unhosted->set_conf(*fields.plan_change_validation, true);
    check(unhosted->get_conf(*fields.plan_change_validation), "explicit full value works without inventing a captured default");
    rejects([&] { lemo::catalyst::rule_executor_settings_from_sql_conf(unhosted); }, "observation host unavailable");
    unhosted->unset_conf(*fields.plan_change_validation);
    rejects([&] { unhosted->get_conf(*fields.plan_change_validation); }, "testing host at SQLConf module initialization");
    check(unhosted->get_conf(*fields.plan_change_log_level) == "TRACE" &&
        !unhosted->get_conf(*fields.plan_change_log_rules) && !unhosted->get_conf(*fields.plan_change_log_batches) &&
        unhosted->get_conf(*fields.lightweight_plan_change_validation), "unknown full default does not poison the other new typed declarations");
    check(!unhosted->case_sensitive_analysis() && unhosted->max_to_string_fields() == 25 &&
        !unhosted->char_varchar_as_string() && unhosted->dataframe_query_context_enabled(),
        "unknown full default does not poison existing supported SQL API settings");
    auto entry = SQLConf::build_conf("spark.sql.scope.number")->int_conf().create_with_default(13);
    auto properties = std::make_shared<lemo::LocalProperties>();
    properties->set_property(entry->key, "7");
    properties->set_property("empty", "");
    auto context = std::make_shared<Context>(properties);
    std::weak_ptr<Context> weak = context;
    lemo::TaskContext::set_task_context(context.get());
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
    lemo::TaskContext::unset();
    context.reset(); second.reset();
    check(!weak.expired() && first->get_conf(*entry) == 11, "retained provider keeps original TaskContext alive after TLS exits");
    first.reset();
    check(weak.expired(), "last wrapper releases TaskContext without cycle");
    Context unowned(properties);
    lemo::TaskContext::set_task_context(&unowned);
    rejects([] { SQLConf::get(); }, "shared ownership");
    SQLConf::with_existing_conf(scoped, [&] { check(SQLConf::get() == scoped, "existing scope does not demand Task ownership when no wrapper is needed"); });
    lemo::TaskContext::unset();
}
void native_task_tls_contracts() {
    auto properties = std::make_shared<lemo::LocalProperties>();
    properties->set_property("spark.sql.native.source", "original");
    auto source = std::make_shared<Context>(properties);
    lemo::TaskContextScope source_scope(source);
    auto source_conf = SQLConf::get();
    check(source_conf->get_conf_string("spark.sql.native.source") == "original", "source Task SQLConf keeps real properties");
    auto native = std::make_shared<lemo::TaskContextImpl>(
        lemo::NativeExecutionIdentity{"native-sql-conf", 7, 23, 4},
        lemo::NativeCancellationView{[] { return false; }, [] {}});
    lemo::TaskExecutionErrors errors;
    bool completed = false;
    native->add_task_completion_listener([&](lemo::TaskContext &) { completed = true; });
    {
        lemo::TaskContextScope native_scope(native);
        try {
            native->run_task_with_listeners([] { SQLConf::get(); }, errors);
            throw std::runtime_error("native Task SQLConf unexpectedly fabricated properties");
        } catch (const lemo::UnsupportedTaskContextPath &) {
            check(bool(errors.primary), "automatic SQLConf refusal remains primary Task error");
            try { std::rethrow_exception(errors.primary); }
            catch (const lemo::UnsupportedTaskContextPath &) {}
        }
        check(completed && native->is_failed() && native->is_completed(), "automatic SQLConf refusal still drains actual Task completion");
        auto explicit_conf = std::make_shared<SQLConf>();
        SQLConf::with_existing_conf(explicit_conf, [&] {
            check(SQLConf::get() == explicit_conf, "existing SQLConf scope remains authoritative under native TLS");
        });
        check(lemo::TaskContext::get() == native.get(), "SQLConf refusal does not replace native TLS");
    }
    check(lemo::TaskContext::get() == source.get() && SQLConf::get()->get_conf_string("spark.sql.native.source") == "original",
        "native scope restores the same source Context and its real property consumer");
}
void readonly_batch_monitor() {
    struct Probe {
        std::mutex mutex;
        std::condition_variable changed;
        bool entered = false, writer_ready = false, finished = false, completed_during_validation = false, stopping = false;
        std::string observed;
    };
    auto probe = std::make_shared<Probe>();
    auto properties = std::make_shared<lemo::LocalProperties>();
    properties->set_property("held", "before");
    auto entry = SQLConf::build_conf("spark.sql.scope.batch-monitor")->int_conf().transform([properties, probe](int32_t value) {
        probe->observed = properties->get_property("held").value(); // Same-thread monitor reentry.
        std::unique_lock<std::mutex> lock(probe->mutex);
        probe->entered = true; probe->changed.notify_all();
        check(probe->changed.wait_for(lock, std::chrono::seconds(2), [&] { return probe->writer_ready || probe->stopping; }) &&
            probe->writer_ready, "readonly batch writer did not become ready before deadline");
        probe->completed_during_validation = probe->changed.wait_for(lock, std::chrono::milliseconds(50), [&] { return probe->finished; });
        return value;
    }).create_optional();
    auto context = std::make_shared<Context>(properties);
    ReadOnlySQLConf conf(context);
    conf.set_conf(SQLConf::Entries{}); // Source empty batch has no mutation to reject.
    std::thread writer([probe, properties] {
        {
            std::unique_lock<std::mutex> lock(probe->mutex);
            if (!probe->changed.wait_for(lock, std::chrono::seconds(2), [&] { return probe->entered || probe->stopping; }) ||
                probe->stopping) return;
            probe->writer_ready = true; probe->changed.notify_all();
        }
        properties->set_property("held", "after");
        std::lock_guard<std::mutex> lock(probe->mutex);
        probe->finished = true; probe->changed.notify_all();
    });
    struct StopWriter {
        std::shared_ptr<Probe> probe;
        std::thread &writer;
        ~StopWriter() {
            { std::lock_guard<std::mutex> lock(probe->mutex);probe->stopping = true;probe->changed.notify_all(); }
            if (writer.joinable()) writer.join();
        }
    } stop_writer{probe, writer};
    std::exception_ptr error;
    try { conf.set_conf(SQLConf::Entries{{entry->key, "1"}}); } catch (...) { error = std::current_exception(); }
    { std::lock_guard<std::mutex> lock(probe->mutex);probe->stopping = true;probe->changed.notify_all(); }
    writer.join();
    check(error && !probe->completed_during_validation && probe->observed == "before" &&
        properties->get_property("held") == "after", "readonly batch converter holds the actual Task properties monitor until rejection");
    rejects([&] { std::rethrow_exception(error); }, "cannot mutate");
}
void scope_and_host_contracts(const std::shared_ptr<Runtime> &runtime) {
    SQLConf::set_runtime(runtime);
    const auto fallback = SQLConf::get_fallback_conf();
    check(SQLConf::get() == fallback && runtime->testing_probes == 0, "ordinary thread reads fallback without testing probe");
    const auto &fields = SQLConfModule::get();
    check(SQLConf::testing_mode() == true, "late host supplies a current testing observation");
    rejects([&] { fallback->get_conf(*fields.plan_change_validation); }, "testing host at SQLConf module initialization");
    rejects([&] { lemo::catalyst::rule_executor_settings_from_sql_conf(fallback); }, "testing host at SQLConf module initialization");
    for (bool explicit_value : {false, true}) {
        fallback->set_conf(*fields.plan_change_validation, explicit_value);
        const auto settings = lemo::catalyst::rule_executor_settings_from_sql_conf(fallback);
        check(settings.testing && settings.full_validation == explicit_value,
            "late host allows explicit full settings without recapturing an unknown default");
    }
    fallback->unset_conf(*fields.plan_change_validation);
    runtime->testing = false;
    check(SQLConf::testing_mode() == false, "current testing observation tracks later native false");
    rejects([&] { fallback->get_conf(*fields.plan_change_validation); }, "testing host at SQLConf module initialization");
    runtime->testing = true;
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
    ResetGetter reset_getter;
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
class OverrideHelper final : public lemo::catalyst::SQLConfHelper {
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
void ownable_existing_scopes() {
    SQLConf::set_runtime(std::make_shared<Runtime>());
    static_assert(!std::is_copy_constructible_v<SQLConf::ExistingScope> && !std::is_move_constructible_v<SQLConf::ExistingScope>);
    static_assert(!std::is_copy_assignable_v<SQLConf::ExistingScope> && !std::is_move_assignable_v<SQLConf::ExistingScope>);
    const auto prior = SQLConf::get();
    auto outer = std::make_shared<SQLConf>();
    auto inner = std::make_shared<SQLConf>();
    {
        auto scope = std::make_unique<SQLConf::ExistingScope>(outer);
        check(SQLConf::get() == outer, "owned existing scope exposes the exact query SQLConf");
        rejects([&] {
            SQLConf::ExistingScope nested(inner);
            check(SQLConf::get() == inner, "owned and lexical scopes compose on the same TLS stack");
            throw std::runtime_error("owned scope body");
        }, "owned scope body");
        check(SQLConf::get() == outer, "throwing inner scope restores the exact outer configuration");
        SQLConf::with_existing_conf(nullptr, [&] { check(SQLConf::get() == prior, "null lexical scope temporarily clears an owned frame"); });
        check(SQLConf::get() == outer, "null lexical scope restores the owned frame");
        std::exception_ptr error;
        std::thread other([&] {
            try {
                check(SQLConf::get() != outer, "ownable scope is not inherited by an unrelated thread");
                SQLConf::ExistingScope nested(inner);
                check(SQLConf::get() == inner, "another thread owns its independent existing scope");
            } catch (...) { error = std::current_exception(); }
        });
        other.join();if(error)std::rethrow_exception(error);
        check(SQLConf::get() == outer, "other-thread activation cannot replace caller TLS");
    }
    check(SQLConf::get() == prior, "destroying an owned frame restores the original configuration");
    std::weak_ptr<SQLConf> weak;
    {
        auto retained = std::make_shared<SQLConf>();weak = retained;
        SQLConf::ExistingScope scope(retained);retained.reset();
        check(!weak.expired() && SQLConf::get() == weak.lock(), "active TLS retains the actual configuration owner");
    }
    check(weak.expired(), "scope exit releases the query configuration without a cycle");
}
void helper_contracts() {
    SQLConf::set_runtime(std::make_shared<Runtime>());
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
        catch (const lemo::catalyst::AnalysisException &error) {
            check(error.condition == "_LEGACY_ERROR_TEMP_3050" && error.parameters.at("k") == stat->key, "static helper error retains source condition and key");
        }
        check(!called && conf->get_conf_string("old") == "retained" && !conf->contains(stat->key), "source setup failure is outside finally; earlier writes remain");
    });
    auto failing = std::make_shared<RestoreFailure>(); failing->set_conf_string("restore", "old");
    SQLConf::with_existing_conf(failing, [&] {
        rejects([&] { helper.with_sql_conf({{"restore", "new"}}, [&] { failing->fail = true; throw std::runtime_error("body-failure"); }); }, "restore-failure");
        check(failing->attempts == 1, "throwing finally runs once and replaces pending body exception");
    });
    ResetGetter reset_getter;
    SQLConf::set_sql_conf_getter([] { return SQLConf::Ptr{}; });
    rejects([&] { helper.with_sql_conf({}, [] {}); }, "null SQLConf");
    SQLConf::set_sql_conf_getter([] { return SQLConf::get_fallback_conf(); });
}
}

TEST(SqlConfScope, TaskContracts) {
    try {
        task_contracts();
    } catch (...) {
        lemo::TaskContext::unset();
        throw;
    }
}

TEST(SqlConfScope, NativeTaskTlsContracts) {
    try {
        native_task_tls_contracts();
    } catch (...) {
        lemo::TaskContext::unset();
        throw;
    }
}

TEST(SqlConfScope, ReadonlyBatchMonitor) {
    try {
        readonly_batch_monitor();
    } catch (...) {
        lemo::TaskContext::unset();
        throw;
    }
}

TEST(SqlConfScope, ScopeAndHostContracts) {
    try {
        scope_and_host_contracts(std::make_shared<Runtime>());
    } catch (...) {
        lemo::TaskContext::unset();
        throw;
    }
}

TEST(SqlConfScope, OwnableExistingScopes) {
    try {
        ownable_existing_scopes();
    } catch (...) {
        lemo::TaskContext::unset();
        throw;
    }
}

TEST(SqlConfScope, HelperContracts) {
    try {
        helper_contracts();
    } catch (...) {
        lemo::TaskContext::unset();
        throw;
    }
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    // Freeze the intentionally unknown module default before any case installs a host.
    (void)SQLConfModule::get();
    if (argc == 2 && std::string(argv[1]) == "--unhosted") {
        testing::GTEST_FLAG(filter) = "SqlConfScope.TaskContracts";
    } else if (argc != 1) {
        return 1;
    } else if (testing::GTEST_FLAG(filter) == "*") {
        // This case needs process-initial host absence, unlike the hosted cases.
        testing::GTEST_FLAG(filter) = "*-SqlConfScope.TaskContracts";
    }
    return RUN_ALL_TESTS();
}
