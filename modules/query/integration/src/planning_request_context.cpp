// Apache Spark 4.0.1 / 29434ea766b0fc3c3bf6eaadb43a8f931133649e:
// SQLExecution.scala:291-317 clones actual Context properties before submission;
// SQLConf.scala:145-157 scopes the same conf identity. Native RAII additionally
// restores properties on failure; no SparkSession frame is transferred.
#include "lemo/common/compilation_diagnostic.hpp"
#include "lemo/cli/planning_request_context.hpp"
#include <exception>
#include <stdexcept>
namespace lemo {
PlanningRequestContext PlanningRequestContext::capture(std::shared_ptr<NativeSparkContext> context,
        sql::internal::SQLConf::Ptr configuration) {
    return lemo::diagnose_compilation("request.capture",__FILE__,__LINE__,[&] { return "capture caller planning context"; },[&]() -> PlanningRequestContext {
    if (!context || !configuration)
        throw std::invalid_argument("planning request context requires actual Context and SQLConf");
    if (util::ThreadContext::is_bound()) return PlanningRequestContext(std::move(context), std::move(configuration));
    auto root = util::ThreadContext::bind_root();
    return PlanningRequestContext(std::move(context), std::move(configuration));

    });
}
PlanningRequestContext::PlanningRequestContext(std::shared_ptr<NativeSparkContext> context,
        sql::internal::SQLConf::Ptr configuration)
    : context_(std::move(context)), configuration_(std::move(configuration)),
      call_site_(context_->get_call_site()), properties_(util::clone_properties(context_->get_local_properties())),
      thread_context_(util::ThreadContext::capture()), diagnostic_context_(CompilationDiagnosticScope::capture_context()) {}
PlanningRequestContext::OwnerScope PlanningRequestContext::activate() const { return OwnerScope(*this); }
PlanningRequestContext::OwnerScope PlanningRequestContext::activate_captured() const { return OwnerScope(*this, false, true); }
PlanningRequestContext::OwnerScope PlanningRequestContext::activate_current(std::shared_ptr<NativeSparkContext> context,
        sql::internal::SQLConf::Ptr configuration) {
    auto request = capture(std::move(context), std::move(configuration));
    return OwnerScope(request, true);
}
PlanningRequestContext::OwnerScope::OwnerScope(const PlanningRequestContext &request, bool current_inline, bool captured_scope)
    try : binding_([&]() -> std::unique_ptr<util::ThreadContext::Binding> {
          if (captured_scope) return nullptr;
          if (!util::ThreadContext::is_bound())
              return std::unique_ptr<util::ThreadContext::Binding>(new util::ThreadContext::Binding(
                  util::ThreadContext::bind(request.thread_context_)));
          if (!current_inline)
              throw std::logic_error("planning request snapshot requires an unbound ThreadContext");
          return nullptr;
      }()),
      captured_binding_(captured_scope ? new util::ThreadContext::CapturedBinding(
          util::ThreadContext::bind_captured(request.thread_context_)) : nullptr),
      context_(request.context_), previous_properties_(context_->get_local_properties()),
      configuration_(request.configuration_), diagnostic_scope_(request.diagnostic_context_) {
    auto properties = util::clone_properties(request.properties_);
    if (!properties) throw std::logic_error("planning request captured null Context properties");
    // Prepare before publishing. Never add callsite overrides to the saved map.
    properties->set_property(util::CallSite::SHORT_FORM, request.call_site_.short_form);
    properties->set_property(util::CallSite::LONG_FORM, request.call_site_.long_form);
    context_->set_local_properties(std::move(properties));
} catch (const std::exception &error) {
    record_compilation_failure(request.diagnostic_context_,"request.activate",__FILE__,__LINE__,&error,error.what());
    throw;
} catch (...) {
    record_compilation_failure(request.diagnostic_context_,"request.activate",__FILE__,__LINE__,nullptr,"non-standard planning activation exception");
    throw;
}
bool PlanningRequestContext::matches_sql_conf(const std::shared_ptr<const sql::internal::SQLConf> &configuration) const noexcept {
    return configuration && configuration == configuration_ && !configuration.owner_before(configuration_) && !configuration_.owner_before(configuration);
}
PlanningRequestContext::OwnerScope::~OwnerScope() noexcept {
    if (thread_ != std::this_thread::get_id()) std::terminate();
    context_->set_local_properties(previous_properties_);
}
} // namespace lemo
