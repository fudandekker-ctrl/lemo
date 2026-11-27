// Request handoff adaptation of Apache Spark 4.0.1 SQLExecution.withThreadLocalCaptured.
#pragma once
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <thread>
#include "lemo/common/compilation_diagnostic.hpp"
namespace lemo {
// Captures caller-owned diagnostic and inheritable state before owner submission.
// SQLConf keeps its real object identity, as withExistingConf does. Active Session
// activation remains the responsibility of NativeReadSession on the owner thread.
class PlanningRequestContext {
public:
    class OwnerScope {
    public:
        ~OwnerScope() noexcept;
        OwnerScope(const OwnerScope &) = delete;
        OwnerScope &operator=(const OwnerScope &) = delete;
        OwnerScope(OwnerScope &&) = delete;
        OwnerScope &operator=(OwnerScope &&) = delete;
    private:
        friend class PlanningRequestContext;
        explicit OwnerScope(const PlanningRequestContext &, bool current_inline = false, bool captured_scope = false);
        // Binding must outlive the actual Context properties and SQLConf scopes.
        const std::unique_ptr<util::ThreadContext::Binding> binding_;
        const std::unique_ptr<util::ThreadContext::CapturedBinding> captured_binding_;
        const std::shared_ptr<NativeSparkContext> context_;
        const std::shared_ptr<LocalProperties> previous_properties_;
        sql::internal::SQLConf::ExistingScope configuration_;
        CompilationDiagnosticScope diagnostic_scope_;
        const std::thread::id thread_ = std::this_thread::get_id();
    };
    static PlanningRequestContext capture(std::shared_ptr<NativeSparkContext>, sql::internal::SQLConf::Ptr);
    // Captured snapshots require an unbound owner thread: ThreadContext cannot
    // replace another bound snapshot through its public API.
    OwnerScope activate() const;
    // Explicit SQLExecution.withThreadLocalCaptured-style scope on an already
    // bound execution thread. The original binding/configuration is restored.
    OwnerScope activate_captured() const;
    // Bind explicit execution adapters to the Session whose real SQLConf was
    // captured; equal configuration values cannot substitute its identity.
    bool matches_sql_conf(const std::shared_ptr<const sql::internal::SQLConf> &) const noexcept;
    // Inline reentrancy captures and activates in this one call, so an older
    // snapshot can never be mixed with a different current DynamicVariable scope.
    static OwnerScope activate_current(std::shared_ptr<NativeSparkContext>, sql::internal::SQLConf::Ptr);
private:
    PlanningRequestContext(std::shared_ptr<NativeSparkContext>, sql::internal::SQLConf::Ptr);
    const std::shared_ptr<NativeSparkContext> context_;
    const sql::internal::SQLConf::Ptr configuration_;
    const util::CallSite call_site_;
    const std::shared_ptr<LocalProperties> properties_;
    const util::ThreadContext::Snapshot thread_context_;
    const LogContext diagnostic_context_;
};
} // namespace lemo
