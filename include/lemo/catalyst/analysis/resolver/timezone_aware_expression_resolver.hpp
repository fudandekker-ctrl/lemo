// Apache Spark 4.0.1 TimezoneAwareExpressionResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "lemo/catalyst/analysis/resolver/resolves_expression_children.hpp"
#include "lemo/catalyst/analysis/resolve_time_zone.hpp"
#include "lemo/catalyst/expressions/cast.hpp"
namespace lemo::catalyst {
class ExpressionResolver;
class TimezoneAwareExpressionResolver final : public execution::PlanningHeapObject,
        public TreeNodeResolver<Expression, Expression, ExpressionResolver>, private ResolvesExpressionChildren {
public:
    using ZoneProvider = ResolveTimeZone::ZoneProvider;
    // Native Cast deliberately has no JVM timeZoneId field. Its existing native
    // binder qualifies the requested environment and returns the bound node.
    using BindNativeCast = PlanningClosure<PlanningBorrow<const Cast>(const PlanningBorrow<const Cast> &, const std::string &)>;
private:
    using StoredZone = typename FieldCodec<ZoneProvider>::Stored;
    using StoredCast = typename FieldCodec<BindNativeCast>::Stored;
    struct GCArgs { std::tuple<StoredZone, StoredCast> fields; };
    friend struct NodeFactory<TimezoneAwareExpressionResolver>;
    static GCArgs prepare(PlanningOwnerAccess &access, ZoneProvider zone = {}, BindNativeCast cast = {}) {
        return {{FieldCodec<ZoneProvider>::store(access, zone), FieldCodec<BindNativeCast>::store(access, cast)}};
    }
public:
    TimezoneAwareExpressionResolver(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override {
        PlanningHeapObject::Trace(visitor); TreeNodeResolver<Expression, Expression, ExpressionResolver>::Trace(visitor); fields_.Trace(visitor);
    }
    Expression::Ptr resolve(PlanningBorrow<const ExpressionResolver>, const Expression::Ptr &) const override;
    Expression::Ptr with_resolved_timezone_copy_tags(const Expression::Ptr &, const std::string &) const;
    Expression::Ptr with_resolved_timezone(const Expression::Ptr &, const std::string &) const;
    std::string session_local_time_zone() const;
private:
    PlanningFields<StoredZone, StoredCast> fields_;
};
} // namespace lemo::catalyst
