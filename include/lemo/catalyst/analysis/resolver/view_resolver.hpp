// Apache Spark 4.0.1 ViewResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/plans/logical/view.hpp"
namespace lemo::catalyst {
class Resolver;
class CatalogManager;
class CteRegistry;
struct ViewResolutionContext {
    int32_t nested_view_depth;
    int32_t max_nested_view_depth;
    void validate(const View &) const;
};
// Same explicit owner invocation as ProjectResolver: the parent Resolver is
// not published during preparation and must not be retained as a raw back-edge.
class ViewResolver final : public execution::PlanningHeapObject, public TreeNodeResolver<View, View, Resolver> {
    using Sources = std::vector<cppgc::Member<const UnresolvedRelation>>;
    using Contexts = std::vector<std::pair<int32_t, int32_t>>;
    struct GCArgs { std::tuple<cppgc::Member<const CatalogManager>, cppgc::Member<const CteRegistry>, Sources, Contexts> fields; };
    friend struct NodeFactory<ViewResolver>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const CatalogManager>, PlanningBorrow<const CteRegistry>);
public:
    ViewResolver(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *) const override;
    PlanningBorrow<const View> resolve(PlanningBorrow<const Resolver>, const PlanningBorrow<const View> &) const override;
    template<class F> LogicalPlan::Ptr with_source_unresolved_relation(
            const PlanningBorrow<const UnresolvedRelation> &relation, F &&body) const {
        if (!relation) throw std::invalid_argument("null source UnresolvedRelation");
        auto access = CurrentAccess::get();
        fields_.get<2>().push_back(access.member(relation));
        struct Restore { const ViewResolver &self; ~Restore() { self.fields_.get<2>().pop_back(); } } restore{*this};
        return std::forward<F>(body)();
    }
private:
    template<class F> std::pair<LogicalPlan::Ptr, ViewResolutionContext> with_view_resolution_context(
            const PlanningBorrow<const View> &view, F &&body) const {
        const auto context = enter_view_resolution_context(view);
        struct Restore { const ViewResolver &self; ~Restore() { self.fields_.get<3>().pop_back(); } } restore{*this};
        return {std::forward<F>(body)(), context};
    }
    ViewResolutionContext enter_view_resolution_context(const PlanningBorrow<const View> &) const;
    void check_owner(PlanningBorrow<const Resolver>) const;
    void check_resolver_guard(const PlanningBorrow<const View> &) const;
    PlanningBorrow<const CatalogManager> catalog_manager() const;
    PlanningBorrow<const CteRegistry> cte_registry() const;
    mutable PlanningFields<cppgc::Member<const CatalogManager>, cppgc::Member<const CteRegistry>, Sources, Contexts> fields_;
};
} // namespace lemo::catalyst
