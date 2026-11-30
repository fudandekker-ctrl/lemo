// Apache Spark 4.0.1 v2ResolutionPlans.scala:213-228, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/catalog/function_catalog.hpp"
namespace lemo::catalyst {
class ResolvedPersistentFunc final : public LeafNodeWithoutStats {
    using Fields = PlanningFields<cppgc::Member<const FunctionCatalog>, QualifiedNative<std::shared_ptr<const Identifier>>, cppgc::Member<const UnboundFunction>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<ResolvedPersistentFunc>;
    static GCArgs prepare(PlanningOwnerAccess &, PlanningBorrow<const FunctionCatalog>, std::shared_ptr<const Identifier>, PlanningBorrow<const UnboundFunction>);
public:
    ResolvedPersistentFunc(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNodeWithoutStats(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    PlanningBorrow<const FunctionCatalog> catalog() const { return CurrentAccess::get().local(fields_.get<0>()); }
    const std::shared_ptr<const Identifier> &identifier() const { return fields_.get<1>().get(); }
    PlanningBorrow<const UnboundFunction> func() const { return CurrentAccess::get().local(fields_.get<2>()); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "ResolvedPersistentFunc"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafNodeWithoutStats::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
class ResolvedNonPersistentFunc final : public LeafNodeWithoutStats {
    using Fields = PlanningFields<std::string, cppgc::Member<const UnboundFunction>>;
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<ResolvedNonPersistentFunc>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string, PlanningBorrow<const UnboundFunction>);
public:
    ResolvedNonPersistentFunc(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafNodeWithoutStats(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &name() const { return fields_.get<0>(); }
    PlanningBorrow<const UnboundFunction> func() const { return CurrentAccess::get().local(fields_.get<1>()); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "ResolvedNonPersistentFunc"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafNodeWithoutStats::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
