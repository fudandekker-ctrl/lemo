// Apache Spark 4.0.1 ViewResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/analysis/resolver/view_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/resolver.hpp"
#include "lemo/catalyst/analysis/resolver/resolver_guard.hpp"
#include "lemo/catalyst/analysis/resolver/explicitly_unsupported_resolver_feature.hpp"
#include "lemo/catalyst/errors/query_compilation_errors.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include <limits>
namespace lemo::catalyst {
void ViewResolutionContext::validate(const View &view) const {
    if (nested_view_depth > max_nested_view_depth)
        throw QueryCompilationErrors::view_depth_exceeds_max_resolution_depth_error(view.desc().identifier, max_nested_view_depth, view);
}
ViewResolver::GCArgs ViewResolver::prepare(PlanningOwnerAccess &access, PlanningBorrow<const CatalogManager> catalog,
        PlanningBorrow<const CteRegistry> ctes) {
    if (!catalog || !ctes) throw std::invalid_argument("null ViewResolver dependencies");
    return {{access.member(catalog), access.member(ctes), Sources{}, Contexts{}}};
}
void ViewResolver::Trace(cppgc::Visitor *visitor) const {
    PlanningHeapObject::Trace(visitor);
    TreeNodeResolver<View, View, Resolver>::Trace(visitor);
    fields_.Trace(visitor);
}
PlanningBorrow<const CatalogManager> ViewResolver::catalog_manager() const {
    auto access = CurrentAccess::get(); return access.local(fields_.get<0>());
}
PlanningBorrow<const CteRegistry> ViewResolver::cte_registry() const {
    auto access = CurrentAccess::get(); return access.local(fields_.get<1>());
}
void ViewResolver::check_owner(PlanningBorrow<const Resolver> owner) const {
    auto access = CurrentAccess::get();
    (void)access.member(owner);
    if (!owner || !access.same_identity(owner->get_view_resolver(), local_self<ViewResolver>()) ||
            !access.same_identity(owner->get_cte_registry(), cte_registry()))
        throw std::invalid_argument("ViewResolver owner mismatch");
}
void ViewResolver::check_resolver_guard(const PlanningBorrow<const View> &view) const {
    auto access = CurrentAccess::get();
    const auto guard = NodeFactory<ResolverGuard>::make(access, catalog_manager(), ResolverGuardSettings::from_current_sql_conf());
    if (!guard->apply(view)) throw ExplicitlyUnsupportedResolverFeature("View body is not supported");
}
ViewResolutionContext ViewResolver::enter_view_resolution_context(const PlanningBorrow<const View> &view) const {
    const auto &contexts = fields_.get<3>();
    ViewResolutionContext next{1, 0};
    if (contexts.empty()) next.max_nested_view_depth = sql::internal::SQLConf::get()->max_nested_view_depth();
    else {
        const auto previous = contexts.back();
        if (previous.first == std::numeric_limits<int32_t>::max()) throw std::overflow_error("nested view depth exceeds Int domain");
        next = {previous.first + 1, previous.second};
    }
    next.validate(*view);
    fields_.get<3>().emplace_back(next.nested_view_depth, next.max_nested_view_depth);
    return next;
}
PlanningBorrow<const View> ViewResolver::resolve(PlanningBorrow<const Resolver> owner,
        const PlanningBorrow<const View> &view) const {
    check_owner(owner);
    if (!view) throw std::invalid_argument("null unresolved View");
    check_resolver_guard(view);
    const auto resolved = with_view_resolution_context(view, [&] {
        // Source intentionally calls the two-argument companion here. Unlike
        // fixed-point ViewResolution, it does not pass createVersion.
        return sql::internal::SQLConf::with_existing_conf(View::effective_sql_conf(view->desc().view_sql_configs(), view->is_temp_view()), [&] {
            // Native name scopes currently use a query-owned insensitive
            // snapshot. Keep incompatible captured configuration explicit until
            // its provider has been qualified; never bind under the wrong mode.
            if (sql::internal::SQLConf::get()->case_sensitive_analysis())
                throw ExplicitlyUnsupportedResolverFeature("Captured case-sensitive View name-scope provider is not qualified");
            return cte_registry()->with_new_scope(true, true, [&] { return owner->lookup_metadata_and_resolve(view->child()); });
        });
    });
    return CurrentOrigin::with_origin(view->origin(), [&] {
        auto access = CurrentAccess::get();
        const auto result = NodeFactory<View>::make(access, view->desc(), view->is_temp_view(), resolved.first);
        result->copy_tags_from(*view);
        return result;
    });
}
} // namespace lemo::catalyst
