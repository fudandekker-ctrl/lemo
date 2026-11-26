// Apache Spark 4.0.1 UnionResolver.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/analysis/resolver/tree_node_resolver.hpp"
#include "lemo/catalyst/analysis/cast_support.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
namespace lemo::catalyst {
class Resolver;
class ExpressionResolver;
class ExpressionIdAssigner;
class NameScopeStack;
class UnionResolver final : public execution::PlanningHeapObject, public TreeNodeResolver<Union, Union, Resolver>, private CastSupport {
public:
    // Source AnsiTypeCoercion/TypeCoercion selection is captured at construction.
    // A missing provider is an unsupported native domain; nullopt is a proven
    // incompatible pair. Binding failures must not be converted into nullopt.
    using FindWiderTypeForTwo = PlanningClosure<std::optional<AnnotatedType>(const AnnotatedType &, const AnnotatedType &, bool ansi)>;
private:
    using Finder = typename FieldCodec<FindWiderTypeForTwo>::Stored;
    struct GCArgs {
        PreparedCast cast;
        std::tuple<cppgc::Member<const NameScopeStack>, cppgc::Member<const ExpressionResolver>, cppgc::Member<const ExpressionIdAssigner>, Finder, bool> fields;
    };
    friend struct NodeFactory<UnionResolver>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const NameScopeStack>, PlanningBorrow<const ExpressionResolver>,
        FindWiderTypeForTwo = {}, CastFactory = {}, bool ansi = true);
public:
    UnionResolver(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), CastSupport(access, std::move(args.cast)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *) const override;
    PlanningBorrow<const Union> resolve(PlanningBorrow<const Resolver>, const PlanningBorrow<const Union> &) const override;
private:
    using Outputs = std::vector<LogicalPlan::Attributes>;
    using Inputs = std::pair<LogicalPlan::Children, Outputs>;
    Inputs perform_projection_based_expression_id_deduplication(const LogicalPlan::Children &, const Outputs &, const std::optional<Outputs> &) const;
    Inputs perform_individual_output_expression_id_deduplication(const LogicalPlan::Children &, const Outputs &) const;
    static bool need_to_coerce_child_outputs(const Outputs &);
    std::vector<AnnotatedType> validate_and_deduce_types(const Union &, const Outputs &) const;
    Inputs coerce_child_outputs(const LogicalPlan::Children &, const Outputs &, const std::vector<AnnotatedType> &) const;
    void check_owner(PlanningBorrow<const Resolver>) const;
    PlanningBorrow<const NameScopeStack> scopes() const;
    PlanningBorrow<const ExpressionResolver> expressions() const;
    PlanningBorrow<const ExpressionIdAssigner> assigner() const;
    FindWiderTypeForTwo finder() const { auto access = CurrentAccess::get(); return FieldRead<Finder>::read(access, fields_.get<3>()); }
    bool ansi_enabled() const { return fields_.get<4>(); }
    PlanningFields<cppgc::Member<const NameScopeStack>, cppgc::Member<const ExpressionResolver>, cppgc::Member<const ExpressionIdAssigner>, Finder, bool> fields_;
};
} // namespace lemo::catalyst
