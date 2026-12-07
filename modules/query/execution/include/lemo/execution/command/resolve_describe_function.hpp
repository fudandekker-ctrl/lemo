// C++ adaptation of Apache Spark 4.0.1 ResolveSessionCatalog, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once

#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/catalog/functions/v1_function.hpp"
#include "lemo/catalyst/plans/logical/resolved_function_plans.hpp"
#include "lemo/catalyst/plans/logical/v2_function_commands.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/execution/command/legacy_function_descriptions.hpp"

namespace lemo::execution::command {
inline PlanningBorrow<const DescribeFunctionCommand> lower_describe_function(const catalyst::DescribeFunction &describe) {
    namespace c = catalyst;
    auto access = c::CurrentAccess::get();
    PlanningBorrow<const c::V1Function> function;
    if (const auto local = access.cast<const c::ResolvedNonPersistentFunc>(describe.child())) {
        function = access.cast<const c::V1Function>(local->func());
    } else if (const auto persistent = access.cast<const c::ResolvedPersistentFunc>(describe.child())) {
        const auto catalog = access.cast<const c::CatalogPlugin>(persistent->catalog());
        if (!catalog || !c::CatalogV2Util::is_session_catalog(catalog))
            throw UnsupportedQueryExecutionPath("DescribeFunction requires the V1 session function catalog");
        function = access.cast<const c::V1Function>(persistent->func());
    } else {
        return {};
    }
    if (!function) throw UnsupportedQueryExecutionPath("DescribeFunction requires V1 function metadata");
    return c::CurrentOrigin::with_origin(describe.origin(), [&] {
        return c::NodeFactory<DescribeFunctionCommand>::make(access, function->info(), describe.is_extended());
    });
}

class ResolveDescribeFunction final : public catalyst::Rule<catalyst::LogicalPlan> {
    using GCArgs = std::string;
    friend struct catalyst::NodeFactory<ResolveDescribeFunction>;

    static GCArgs prepare(PlanningOwnerAccess &) { return "lemo.execution.ResolveDescribeFunction"; }

public:
    ResolveDescribeFunction(PlanningOwnerAccess &access, GCArgs &&name) noexcept
        : Rule(access, std::move(name)) {}

    Ptr apply(const Ptr &plan) const override {
        auto access = catalyst::CurrentAccess::get();
        if (const auto describe = access.cast<const catalyst::DescribeFunction>(plan))
            if (const auto command = lower_describe_function(*describe)) return command;
        return plan;
    }
};
} // namespace lemo::execution::command
