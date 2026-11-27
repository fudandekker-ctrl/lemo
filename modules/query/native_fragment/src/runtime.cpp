#include "lemo/native_planning/runtime.hpp"
#include "lemo/native_planning/detail/runtime_functions.hpp"
#include "lemo/duckdb/builtin_identity.hpp"
#include "lemo/native_planning/optimizer.hpp"
#include <duckdb.hpp>
#include <duckdb/main/config.hpp>
#include <duckdb/main/valid_checker.hpp>
#include <stdexcept>
#include <map>
#include <mutex>

namespace lemo {
namespace {
struct RuntimeOwners {
    std::mutex mutex;
    std::map<const NativePlanningRuntime *, std::weak_ptr<NativePlanningRuntime>> owners;
};
RuntimeOwners &runtime_owners() { static RuntimeOwners owners; return owners; }
}
std::shared_ptr<NativePlanningRuntime> NativePlanningRuntime::create_native_safe(const NativeOptimizerOptions &options) {
    auto runtime = std::make_shared<NativePlanningRuntime>(options);
    auto &registry = runtime_owners();
    std::lock_guard<std::mutex> guard(registry.mutex);
    for (auto it = registry.owners.begin(); it != registry.owners.end();)
        if (it->second.expired()) it = registry.owners.erase(it); else ++it;
    registry.owners.emplace(runtime.get(), runtime);
    return runtime;
}
bool NativePlanningRuntime::is_native_safe(const std::shared_ptr<NativePlanningRuntime> &runtime) {
    if (!runtime) return false;
    auto &registry = runtime_owners();
    std::lock_guard<std::mutex> guard(registry.mutex);
    const auto found = registry.owners.find(runtime.get());
    if (found == registry.owners.end()) return false;
    const auto actual = found->second.lock();
    return actual && actual.get() == runtime.get() &&
        !actual.owner_before(runtime) && !runtime.owner_before(actual);
}
NativeOptimizerOptions physical_kernel_options(NativeOptimizerOptions options) {
    options.rules.emplace(NativeOptimizerRule::InClause, false);
    const auto grouping = options.rules.find(NativeOptimizerRule::DistributedGroupingSets);
    if (grouping == options.rules.end() || grouping->second)
        options.rules[NativeOptimizerRule::GroupingSets] = false;
    return options;
}
struct NativePlanningRuntime::Impl {
    std::set<NativeOptimizerRule> disabled;
    duckdb::DBConfig config;
    std::unique_ptr<duckdb::DuckDB> database;
    explicit Impl(const NativeOptimizerOptions &options) {
        config.SetOptionByName("enable_external_access", duckdb::Value::BOOLEAN(false));
        config.SetOptionByName("autoload_known_extensions", duckdb::Value::BOOLEAN(false));
        config.SetOptionByName("autoinstall_known_extensions", duckdb::Value::BOOLEAN(false));
        disabled = disabled_native_optimizer_rules(physical_kernel_options(options));
        apply_native_optimizer_options(config, physical_kernel_options(options));
        database = std::make_unique<duckdb::DuckDB>(nullptr, &config);
        duckdb::Connection connection(*database);
        if(!builtin_identities_ready())initialize_builtin_identities(connection);
        native_query_detail::register_public_sum_result(connection);
    }
};
NativePlanningRuntime::NativePlanningRuntime(const NativeOptimizerOptions &options)
    : impl_(std::make_unique<Impl>(options)) {}
NativePlanningRuntime::~NativePlanningRuntime() = default;
duckdb::DuckDB &NativePlanningRuntime::database() const {
    auto &database = *impl_->database;
    if (duckdb::ValidChecker::IsInvalidated(*database.instance))
        throw std::runtime_error("native planning instance invalidated: " +
            duckdb::ValidChecker::InvalidatedMessage(*database.instance));
    return database;
}
void NativePlanningRuntime::require_options(const NativeOptimizerOptions &options) const {
    if (disabled_native_optimizer_rules(physical_kernel_options(options)) != impl_->disabled)
        throw std::invalid_argument("native planning optimizer options differ from shared instance configuration");
}
}
