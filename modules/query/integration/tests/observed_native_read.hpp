#pragma once
#include "../../../../tests/support/semantic_call_site.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/plans/logical/hints.hpp"
#include "lemo/cli/native_read_planning.hpp"
#include "lemo/cli/native_read_session.hpp"
#include "lemo/cli/native_result_stage.hpp"
#include "lemo/cli/planning_runtime_bootstrap.hpp"
#include "lemo/execution/experimental_methods.hpp"
#include "lemo/native_planning/catalyst_query.hpp"
#include "lemo/native_planning/fixed_scan.hpp"
#include "lemo/native_planning/query.hpp"
#include "lemo/native_planning/runtime.hpp"
#include "lemo/rdd/native_spark_context.hpp"
#include "lemo/rdd/thread_context.hpp"
#include "lemo/spark_task/native_rdd.hpp"
#include "lemo/spark_task/native_rdd_planning.hpp"
#include <functional>

namespace lemo::test {
class NoReadHints final : public catalyst::HintErrorHandler {
    friend struct catalyst::NodeFactory<NoReadHints>;
    using GCArgs = std::tuple<>;
    static GCArgs prepare(execution::PlanningOwnerAccess &) { return {}; }
public:
    NoReadHints(execution::PlanningOwnerAccess &access, GCArgs &&) noexcept : HintErrorHandler(access) {}
    void hint_not_recognized(const std::string &, const std::vector<catalyst::Expression::Ptr> &) const override { fail(); }
    void hint_relations_not_found(const std::string &, const std::vector<std::any> &,
            const std::set<std::vector<std::string>> &) const override { fail(); }
    void join_not_found_for_join_hint(const catalyst::HintInfo &) const override { fail(); }
    void join_hint_not_supported(const catalyst::HintInfo &, const std::string &) const override { fail(); }
    void hint_overridden(const catalyst::HintInfo &) const override { fail(); }
private:
    [[noreturn]] static void fail() { throw catalyst::UnsupportedAnalysisPath("unexpected hint in fixed read"); }
};

// The factory authenticates the original Job pointer. Install the listener on
// the lowered Job while the actual SQL RDD and Session are still in scope.
inline CompiledQuery observed_native_read(execution::PlanningDispatcher owner, const NativeQuery &query,
        const TableCatalog &fixed, const std::function<void(NativeJobCompilation &)> &observe) {
    std::optional<CompiledQuery> result;
    owner.invoke([&](execution::PlanningOwnerAccess &access) {
        auto binding = util::ThreadContext::bind_root();
        auto runtime = NativePlanningRuntime::create_native_safe();
        auto context = NativeSparkContext::create_native_safe(LEMO_TEST_SEMANTIC_CALL_SITE(),
            NativeShuffleHostOptions(false, NoExternalDriverRegistration{}, {}));
        auto services = NativePlanningServicesAttachment::create_runtime(runtime, context);
        auto connection = NativeReadConnectionAttachment::create(std::make_unique<duckdb::Connection>(runtime->database()));
        configure_native_query_dialect(*connection.get(), query);
        const auto prepared = native_preparation_detail::prepare_standard_read(4, NativePlanningOptions{}, false, false, false);
        auto configuration = prepared.configure(access);
        const auto backend = catalyst::NodeFactory<NativeSparkPlanRDDBackend>::make(access,
            services.with_environment(*connection.get()));
        auto session = NativeReadSession::create(access, connection, make_bound_native_read_catalog(access),
            catalyst::NodeFactory<NoReadHints>::make(access), NativeReadSQLConfAttachment::acquire(prepared.conf),
            catalyst::NodeFactory<sql::ExperimentalMethods>::make(access), backend,
            make_native_read_log_diagnostics(access), NativeReadCachePolicy::DisabledRegistration, std::move(configuration.session));
        auto provider = make_native_fixed_read_builder(access, fixed, configuration.split);
        auto logical = build_catalyst_query(connection, query, std::move(provider));
        const auto qe = session->execute_plan(logical);
        const auto view = qe->to_rdd();
        const auto storage = scalar_storage_schema(query.native_blocks.back().output_schema);
        auto lowered = lower_native_rdd_execution(view, prepared.identity, prepared.session, storage, owner);
        if (!lowered.query.native_job || !lowered.query.validation)
            throw std::logic_error("observed read requires a validated native Job");
        auto job = std::make_shared<NativeJobCompilation>(*lowered.query.native_job);
        observe(*job);
        lowered.query.native_job = std::move(job);
        lowered.query.result_action_factory = make_native_result_action_factory(access, lowered, view, session,
            PlanningRequestContext::capture(context, prepared.conf));
        result.emplace(std::move(lowered.query));
    });
    return std::move(result.value());
}
} // namespace lemo::test
