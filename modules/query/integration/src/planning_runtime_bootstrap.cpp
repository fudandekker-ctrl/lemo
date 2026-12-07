#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/configuration/spark_env_utils.hpp"

namespace lemo {
namespace {
class NativePlanningSQLConfRuntime final : public sql::internal::SQLConfRuntime {
public:
    NativePlanningSQLConfRuntime(internal::config::SystemProvider properties, bool (*scheduler_thread)() noexcept)
        : properties_(std::move(properties)), scheduler_thread_(scheduler_thread) {}
    bool is_scheduler_event_loop_thread() const override {
        return scheduler_thread_();
    }
    bool is_testing() const override { return util::SparkEnvUtils::is_testing(properties_); }
private:
    const internal::config::SystemProvider properties_;
    bool (*const scheduler_thread_)() noexcept;
};
}
void install_native_planning_sql_conf_runtime(
    internal::config::SystemProvider properties, bool (&scheduler_thread)() noexcept) {
    // SystemProvider's default constructor intentionally has no native source.
    // Validate the required source even when SPARK_TESTING would short-circuit
    // the source helper; failures do not publish a fabricated runtime.
    (void)properties.get("spark.testing");
    sql::internal::SQLConf::set_runtime(std::make_shared<NativePlanningSQLConfRuntime>(std::move(properties), scheduler_thread));
}

} // namespace lemo
