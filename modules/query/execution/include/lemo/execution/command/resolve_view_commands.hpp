// C++ adaptation of Apache Spark 4.0.1 ResolveSessionCatalog, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once

#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/analysis/name_resolution_error.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/plans/logical/catalog_relation_descriptions.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include "lemo/execution/command/create_view_command.hpp"

namespace lemo::execution::command {
inline std::optional<catalyst::TableIdentifier> legacy_view_identifier(const catalyst::LogicalPlan::Ptr &plan) {
    namespace c = catalyst;
    auto access = c::CurrentAccess::get();
    if (const auto view = access.cast<const c::ResolvedPersistentView>(plan)) {
        const auto &identifier = view->identifier();
        const auto &names = identifier->name_space();
        if (!c::CatalogV2Util::is_session_catalog(view->catalog()) || names.size() != 1)
            throw UnsupportedQueryExecutionPath("view command requires a qualified view in the session catalog");
        return c::TableIdentifier(identifier->name(), names.front(), view->catalog()->name());
    }
    if (const auto view = access.cast<const c::ResolvedTempView>(plan)) {
        const auto &identifier = view->identifier();
        const auto &names = identifier->name_space();
        if (names.size() > 1)
            throw UnsupportedQueryExecutionPath("temporary view identifier has more than one namespace part");
        const auto database = names.empty() ? std::nullopt : std::optional<std::string>(names.front());
        return c::TableIdentifier(identifier->name(), database);
    }
    return {};
}

class ResolveViewCommands final : public catalyst::Rule<catalyst::LogicalPlan> {
    using GCArgs = std::string;
    friend struct catalyst::NodeFactory<ResolveViewCommands>;

    static GCArgs prepare(PlanningOwnerAccess &) { return "lemo.execution.ResolveViewCommands"; }

public:
    ResolveViewCommands(PlanningOwnerAccess &access, GCArgs &&name) noexcept
        : Rule(access, std::move(name)) {}

    Ptr apply(const Ptr &plan) const override {
        namespace c = catalyst;
        if (!plan) throw std::invalid_argument("ResolveViewCommands requires a logical plan");
        auto access = c::CurrentAccess::get();
        return plan->resolve_operators_up_with_pruning([](const c::TreePatternBits &bits) {
            return bits.contains_pattern(c::TreePattern::COMMAND);
        }, c::unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
            if (const auto alter = access.cast<const c::AlterViewAs>(node)) {
                const auto name = legacy_view_identifier(alter->child());
                if (!name) return {};
                return c::CurrentOrigin::with_origin(alter->origin(), [&]() -> Ptr {
                    return c::NodeFactory<AlterViewAsCommand>::make(access, *name, alter->original_text(), alter->query());
                });
            }
            const auto create = access.cast<const c::CreateView>(node);
            if (!create) return {};
            const auto target = access.cast<const c::ResolvedIdentifier>(create->child());
            if (!target) return {};
            const auto catalog = target->catalog();
            if (!c::CatalogV2Util::is_session_catalog(catalog))
                throw c::AnalysisException("_LEGACY_ERROR_TEMP_1184", "",
                    {{"plugin", catalog->name()}, {"ability", "views"}}, create->origin(),
                    "Catalog does not support views");
            const auto &identifier = target->identifier();
            const auto &names = identifier->name_space();
            if (names.size() != 1)
                throw c::AnalysisException("REQUIRES_SINGLE_PART_NAMESPACE", "42K05",
                    {{"sessionCatalog", c::CatalogManager::SESSION_CATALOG_NAME}, {"namespace", c::quote_resolution_name(names)}},
                    create->origin(), "The session catalog requires a single-part namespace");
            return c::CurrentOrigin::with_origin(create->origin(), [&]() -> Ptr {
                const c::TableIdentifier name(identifier->name(), names.front(), catalog->name());
                return c::NodeFactory<CreateViewCommand>::make(access, name, create->user_specified_columns(),
                    create->comment(), create->collation(), create->properties(), create->original_text(), create->query(),
                    create->allow_existing(), create->replace(), c::ViewType::PersistedView, create->view_schema_mode());
            });
        });
    }
};
} // namespace lemo::execution::command
