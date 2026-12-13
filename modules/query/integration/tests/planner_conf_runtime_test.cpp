#include "gtest_runner.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/master/task_scheduler.hpp"
#include <cstdlib>
#include <iostream>
#include <optional>
#include <string>
namespace {
using lemo::sql::internal::SQLConf;
namespace config=lemo::internal::config;
void check(bool value,const char *message) { if(!value)throw std::runtime_error(message); }
template<class F> void rejects(F action,const std::string &fragment) {
    try { action(); }
    catch(const std::exception &error) { if(std::string(error.what()).find(fragment)!=std::string::npos)return;throw; }
    throw std::runtime_error("expected SQLConf runtime refusal");
}
class RestoreEnvironment {
public:
    explicit RestoreEnvironment(std::string key) : key_(std::move(key)) {
        if(const auto *value=std::getenv(key_.c_str()))before_=value;
    }
    ~RestoreEnvironment() {
        if(before_)::setenv(key_.c_str(),before_->c_str(),1);else ::unsetenv(key_.c_str());
    }
private:
    const std::string key_;
    std::optional<std::string> before_;
};
void install_environment_runtime() {
    lemo::install_native_planning_sql_conf_runtime(config::SystemProvider([](const std::string &key) {
        if(key!="spark.testing")throw std::runtime_error("unexpected native property key");
        return config::EnvProvider{}.get(key);
    }), lemo::TaskSchedulerImpl::is_current_scheduler_thread);
}
void runtime_contracts() {
    RestoreEnvironment restore_env("SPARK_TESTING"),restore_property("spark.testing");
    ::unsetenv("SPARK_TESTING");::unsetenv("spark.testing");
    check(!SQLConf::testing_mode(),"process has no invented SQLConf runtime before bootstrap");
    rejects([] { lemo::install_native_planning_sql_conf_runtime(config::SystemProvider{}, lemo::TaskSchedulerImpl::is_current_scheduler_thread); },"Native JVM-system-property equivalent is not connected");
    rejects([] { lemo::install_native_planning_sql_conf_runtime(config::SystemProvider([](const std::string &) -> std::optional<std::string> {
        throw std::runtime_error("actual process property failure");
    }), lemo::TaskSchedulerImpl::is_current_scheduler_thread); },"actual process property failure");
    check(!SQLConf::testing_mode(),"failed required property binding does not publish a false runtime");
    install_environment_runtime();
    check(SQLConf::testing_mode()==false,"actual absent process flags yield native non-testing mode");
    // Installation precedes the first companion access and supplies its real
    // testing observation, without constructing an active/default Session.
    const auto fallback=SQLConf::get();
    check(fallback==SQLConf::get_fallback_conf() && !lemo::TaskSchedulerImpl::is_current_scheduler_thread(),
        "ordinary native caller retains the real fallback path and thread observation");
    ::setenv("spark.testing","false",1);
    check(SQLConf::testing_mode()==true,"source spark.testing is presence-based even when its text is false");
    ::unsetenv("spark.testing");::setenv("SPARK_TESTING","",1);
    check(SQLConf::testing_mode()==true,"source SPARK_TESTING uses actual environment presence including empty string");
    ::unsetenv("SPARK_TESTING");
    check(SQLConf::testing_mode()==false,"same production runtime observes current actual flags rather than caching false");
    auto query=std::make_shared<SQLConf>();query->set_conf_string("spark.sql.optimizer.maxIterations","7");
    {
        SQLConf::ExistingScope active(query);
        check(SQLConf::get()==query && SQLConf::get()->optimizer_max_iterations()==7,
            "ownable activation selects the actual query configuration under the production runtime");
    }
    check(SQLConf::get()==fallback,"query activation exit restores fallback without installing identity session getter");
    rejects([] { lemo::install_native_planning_sql_conf_runtime(config::SystemProvider([](const std::string &) -> std::optional<std::string> {
        throw std::runtime_error("replacement property failure");
    }), lemo::TaskSchedulerImpl::is_current_scheduler_thread); },"replacement property failure");
    check(SQLConf::testing_mode()==false && SQLConf::get()==fallback,"failed runtime replacement preserves the installed actual source");
}
}

TEST(NativePlannerConfRuntime, RuntimeContracts) {
    runtime_contracts();
}

int main(int argc, char **argv) {
    lemo::test::initialize_googletest(argc, argv);
    return RUN_ALL_TESTS();
}
