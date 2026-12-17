#include "lemo/spark_task/native_rdd_services.hpp"
#include "lemo/common/startup_trace.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include "lemo/duckdb/planning_connection.hpp"
#include <duckdb.hpp>

namespace lemo {
namespace {
class BoundCompileSession final : public NativeRDDCompileSession {
public:
    BoundCompileSession(std::unique_ptr<NativeRDDCompileSession> session, const std::string &environment,
            NativePlanningCancellation cancellation)
        : session_(std::move(session)), cancellation_(std::move(cancellation)) {
        if (!session_) throw std::invalid_argument("missing native compile session");
        cancellation_.check();
        subscription_ = cancellation_.subscribe(session_->connection());
        adopt_native_binding_environment(session_->connection(), environment);
        cancellation_.check();
    }
    duckdb::Connection &connection() override {
        cancellation_.check();
        (void)capture_native_binding_environment(session_->connection());
        return session_->connection();
    }
private:
    const std::unique_ptr<NativeRDDCompileSession> session_;
    const NativePlanningCancellation cancellation_;
    // Withdraw/drain the callback before destroying the underlying session.
    std::shared_ptr<void> subscription_;
};
class BoundPlanningServices final : public NativeRDDPlanningServices {
public:
    BoundPlanningServices(std::shared_ptr<const NativeRDDPlanningServices> services, std::string environment,
            NativePlanningCancellation cancellation)
        : services_(std::move(services)), environment_(std::move(environment)), cancellation_(std::move(cancellation)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return services_->spark_context(); }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        StartupTrace timing("master", "native_region.open_session");
        cancellation_.check();
        return std::make_unique<BoundCompileSession>(services_->open_compile_session(), environment_, cancellation_);
    }
private:
    const std::shared_ptr<const NativeRDDPlanningServices> services_;
    const std::string environment_;
    const NativePlanningCancellation cancellation_;
};
class RuntimeCompileSession final : public NativeRDDCompileSession {
public:
    explicit RuntimeCompileSession(std::shared_ptr<NativePlanningRuntime> runtime)
        : runtime_(std::move(runtime)), connection_(runtime_->database()) {}
    duckdb::Connection &connection() override { return connection_; }
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    duckdb::Connection connection_;
};

// This concrete source is deliberately private. The only outward value is the
// prepared attachment; callers cannot supply another services control block.
class RuntimePlanningServices final : public NativeRDDPlanningServices {
public:
    RuntimePlanningServices(std::shared_ptr<NativePlanningRuntime> runtime,
            std::shared_ptr<NativeSparkContext> context)
        : runtime_(std::move(runtime)), context_(std::move(context)) {}
    std::shared_ptr<SparkContext> spark_context() const override { return context_; }
    std::unique_ptr<NativeRDDCompileSession> open_compile_session() const override {
        return std::make_unique<RuntimeCompileSession>(runtime_);
    }
private:
    const std::shared_ptr<NativePlanningRuntime> runtime_;
    const std::shared_ptr<NativeSparkContext> context_;
};
} // namespace
bool has_native_fixed_binding_environment(const NativeRDDPlanningServices &services) noexcept {
    return dynamic_cast<const BoundPlanningServices *>(&services) != nullptr;
}

NativePlanningServicesAttachment NativePlanningServicesAttachment::with_environment(duckdb::Connection &connection) const {
    return with_environment(connection, {});
}
NativePlanningServicesAttachment NativePlanningServicesAttachment::with_environment(duckdb::Connection &connection,
        NativePlanningCancellation cancellation) const {
    if (!services_) throw std::invalid_argument("missing native planning services");
    cancellation.check();
    auto services = std::make_shared<BoundPlanningServices>(services_, capture_native_binding_environment(connection),
        std::move(cancellation));
    return NativePlanningServicesAttachment(std::move(services), context_);
}

NativePlanningServicesAttachment NativePlanningServicesAttachment::create_runtime(
        std::shared_ptr<NativePlanningRuntime> runtime, std::shared_ptr<NativeSparkContext> context) {
    if (!NativePlanningRuntime::is_native_safe(runtime))
        throw std::invalid_argument("native planning services require the actual controlled Runtime backing");
    if (!NativeSparkContext::is_native_safe(context))
        throw std::invalid_argument("native planning services require the actual controlled Context backing");
    auto services = std::make_shared<RuntimePlanningServices>(std::move(runtime), context);
    return NativePlanningServicesAttachment(std::move(services), std::move(context));
}
} // namespace lemo
