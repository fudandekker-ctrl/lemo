// Apache Spark 4.0.1 unresolved.scala:417-520,766-767, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/analysis/star.hpp"
namespace lemo::catalyst {
class UnresolvedStarBase : public Star, public detail::UnevaluableMarker {
protected:
    UnresolvedStarBase(PlanningOwnerAccess &access, PreparedOrigin &&origin) noexcept
        : Star(access, std::move(origin)) {}
public:
    using Target = std::optional<std::vector<std::string>>;
    using Attributes = std::vector<AttributePtr>;
    using Expanded = std::vector<NamedExpressionPtr>;
    // Frame-local lookup passed by the plan/scope owning name resolution.
    using Resolve = std::function<NamedExpressionPtr(const std::vector<std::string> &, const Resolver &)>;
    virtual const Target &target() const = 0;
    bool is_qualified_by_table(const LogicalPlan &, const Resolver &) const;
    Expanded expand(const LogicalPlan &, const Resolver &) const override;
    Expanded expand_star(const Attributes &, const Attributes &, const Resolve &,
        const Attributes &, const Resolver &, bool cleanup_nested_aliases = false) const;
protected:
    static bool matched_qualifier(const Attribute &, const std::vector<std::string> &, const Resolver &);
};
class UnresolvedStar final : public LeafLike<UnresolvedStarBase>, public LeafExpressionMarker {
    using Fields = PlanningFields<Target>;
    struct GCArgs { PreparedOrigin origin; LeafLike<UnresolvedStarBase>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<UnresolvedStar>;
    static GCArgs prepare(PlanningOwnerAccess &access, Target target = {}) {
        auto origin = capture_origin();
        auto children = LeafLike<UnresolvedStarBase>::prepare_children(access, {});
        return {std::move(origin), std::move(children), Fields({std::move(target)})};
    }
public:
    UnresolvedStar(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafLike(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const Target &target() const override { return fields_.get<0>(); }
    std::string node_name() const override { return "UnresolvedStar"; }
    std::string simple_string(int32_t = 25) const override { return arg_string(25); }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafLike<UnresolvedStarBase>::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("UnresolvedStar is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<UnresolvedStar>::make(access, target());
    }
    bool same_parameters(const Expression &other) const override { return target() == static_cast<const UnresolvedStar &>(other).target(); }
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
