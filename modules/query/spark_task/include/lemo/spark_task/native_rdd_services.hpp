#pragma once
#include <memory>
#include <string>
#include <vector>
#include <stdexcept>
#include <type_traits>
#include "lemo/catalyst/trees/planning_native.hpp"
namespace duckdb { class Connection; }
namespace lemo {
class DuckDBExecutor;
class SparkContext;
class TaskContext;
class NativePlanningRuntime;
class NativePlanningCancellation;
class NativeSparkContext;
// A real compilation connection with an exclusively owned session/catalog
// scope. Services must supply the query's actual binding environment.
class NativeRDDCompileSession {
public:
    virtual ~NativeRDDCompileSession() = default;
    virtual duckdb::Connection &connection() = 0;
};
// Every returned location remains valid for this typed lease's whole lifetime.
// A provider may locate only the supplied selected URIs, never resolve latest,
// resplit, substitute another snapshot, or discover additional input files.
class NativeRDDInputLease {
public:
    virtual ~NativeRDDInputLease() = default;
    virtual std::string resolve_selected_uri(const std::string &) = 0;
};
// Services/leases must not retain a TaskContext strongly: Context completion
// listeners retain input lifetime, so a Task back-reference would form a cycle.
class NativeRDDPlanningServices {
public:
    virtual ~NativeRDDPlanningServices() = default;
    virtual std::shared_ptr<SparkContext> spark_context() const = 0;
    virtual std::unique_ptr<NativeRDDCompileSession> open_compile_session() const = 0;
};
// Only task-local computation installs these services. Master EP compilation
// needs the planning base, never a dummy executor/lease provider.
class NativeRDDTaskServices : public NativeRDDPlanningServices {
public:
    // Unique ownership makes each compute attempt's executor independent.
    // TaskContext is borrowed only for this call; retain weak/token cancellation
    // associations, never a strong Context in services/executor/lease callbacks.
    virtual std::unique_ptr<DuckDBExecutor> create_executor(TaskContext &) const = 0;
    // selected_uris is borrowed for the call; the returned lease owns all
    // required locator values/resources until native stream closure.
    virtual std::unique_ptr<NativeRDDInputLease> open_input_lease(
        const std::vector<std::string> &selected_uris, std::shared_ptr<DuckDBExecutor>) const = 0;
};
// Only the controlled query-bound wrapper guarantees immutable settings for
// lexical compilation reuse; arbitrary providers retain ordinary compilation.
bool has_native_fixed_binding_environment(const NativeRDDPlanningServices &) noexcept;

// The erased interface itself is not a native eligibility domain. Its concrete
// producer must first prepare and qualify an exact graph-free implementation,
// including its actual backing. No raw shared_ptr-to-interface constructor is
// available, and no planning root/borrow is retained by this native value.
class NativePlanningServicesAttachment final {
public:
    // This source creates the standard-owned services block itself and retains
    // the exact registered Runtime and Context, including their identities.
    static NativePlanningServicesAttachment create_runtime(
        std::shared_ptr<NativePlanningRuntime>, std::shared_ptr<NativeSparkContext>);
    // Query-owned view: every later compile/AQE session adopts this environment.
    NativePlanningServicesAttachment with_environment(duckdb::Connection &) const;
    NativePlanningServicesAttachment with_environment(duckdb::Connection &, NativePlanningCancellation) const;
    template<class Concrete>
    static NativePlanningServicesAttachment from(
            catalyst::QualifiedNative<std::shared_ptr<Concrete>> services) {
        static_assert(std::is_base_of_v<NativeRDDPlanningServices, std::remove_const_t<Concrete>> &&
            std::is_final_v<std::remove_const_t<Concrete>>,
            "native planning services require a reviewed final concrete provider");
        if (!services.get()) throw std::invalid_argument("missing qualified native planning services");
        auto context = services.get()->spark_context();
        if (!context) throw std::invalid_argument("qualified native planning services have no actual Context");
        return NativePlanningServicesAttachment(services.get(), std::move(context));
    }
    const std::shared_ptr<const NativeRDDPlanningServices> &get() const noexcept { return services_; }
    const std::shared_ptr<SparkContext> &context() const noexcept { return context_; }
private:
    NativePlanningServicesAttachment(std::shared_ptr<const NativeRDDPlanningServices> services,
            std::shared_ptr<SparkContext> context) noexcept
        : services_(std::move(services)), context_(std::move(context)) {}
    std::shared_ptr<const NativeRDDPlanningServices> services_;
    std::shared_ptr<SparkContext> context_;
};
} // namespace lemo

namespace lemo::catalyst {
template<> struct NativeQualification<NativePlanningServicesAttachment> {
    static NativePlanningServicesAttachment prepare(NativePlanningServicesAttachment services) {
        validate(services); return services;
    }
    static void validate(const NativePlanningServicesAttachment &services) {
        if (!services.get() || !services.context()) throw std::invalid_argument("missing prepared native planning services");
    }
};
} // namespace lemo::catalyst
