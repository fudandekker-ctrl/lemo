#include "cspark/spark_task/native_rdd_services.hpp"
#include "cspark/native_planning/runtime.hpp"
#include "cspark/rdd/native_spark_context.hpp"
#include <duckdb.hpp>

namespace cspark {
namespace {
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

NativePlanningServicesAttachment NativePlanningServicesAttachment::create_runtime(
        std::shared_ptr<NativePlanningRuntime> runtime, std::shared_ptr<NativeSparkContext> context) {
    if (!NativePlanningRuntime::is_native_safe(runtime))
        throw std::invalid_argument("native planning services require the actual controlled Runtime backing");
    if (!NativeSparkContext::is_native_safe(context))
        throw std::invalid_argument("native planning services require the actual controlled Context backing");
    auto services = std::make_shared<RuntimePlanningServices>(std::move(runtime), context);
    return NativePlanningServicesAttachment(std::move(services), std::move(context));
}
} // namespace cspark
