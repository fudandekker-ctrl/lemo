// Apache Spark 4.0.1 unresolved.scala:188-248, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache 2.0.
#pragma once
#include "lemo/catalyst/analysis/unresolved_plan.hpp"
#include "lemo/catalyst/function_identifier.hpp"
namespace lemo::catalyst {
class UnresolvedTableValuedFunction final : public UnresolvedLeafNode {
    using Fields = PlanningFields<std::vector<std::string>, std::vector<cppgc::Member<const Expression>>, bool>;
    struct GCArgs { PreparedOrigin origin; LeafLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<UnresolvedTableValuedFunction>;
    static GCArgs prepare(PlanningOwnerAccess &, std::vector<std::string>, Expressions, bool = false);
    static GCArgs prepare(PlanningOwnerAccess &access, std::string name, Expressions arguments) {
        return prepare(access, std::vector<std::string>{std::move(name)}, std::move(arguments));
    }
    static GCArgs prepare(PlanningOwnerAccess &access, FunctionIdentifier name, Expressions arguments) {
        // Source CatalogV2Implicits.FunctionIdentifierHelper.asMultipart.
        std::vector<std::string> parts;
        if (name.database) parts.push_back(*name.database);
        parts.push_back(name.func_name);
        return prepare(access, std::move(parts), std::move(arguments));
    }
public:
    UnresolvedTableValuedFunction(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &name() const { return fields_.get<0>(); }
    PlanningChildrenView<const Expression> function_args() const { return member_view(fields_.get<1>()); }
    bool is_streaming() const override { return fields_.get<2>(); }
    std::string node_name() const override { return "UnresolvedTableValuedFunction"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedLeafNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return function_args().to_vector(); }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_TABLE_VALUED_FUNCTION}; }
private:
    const Fields fields_;
};
class UnresolvedTVFAliases final : public UnresolvedUnaryNode {
    using Fields = PlanningFields<std::vector<std::string>, std::vector<std::string>>;
    struct GCArgs { PreparedOrigin origin; UnaryLike<LogicalPlan>::PreparedChildren children; Fields fields; };
    friend struct NodeFactory<UnresolvedTVFAliases>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::vector<std::string> name, Ptr child, std::vector<std::string> names) {
        auto origin = capture_origin();
        auto children = UnaryLike<LogicalPlan>::prepare_children(access, Children{child});
        return {std::move(origin), std::move(children), Fields({std::move(name), std::move(names)})};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, std::string name, Ptr child, std::vector<std::string> names) {
        return prepare(access, std::vector<std::string>{std::move(name)}, child, std::move(names));
    }
    static GCArgs prepare(PlanningOwnerAccess &access, FunctionIdentifier name, Ptr child, std::vector<std::string> names) {
        std::vector<std::string> parts;
        if (name.database) parts.push_back(*name.database);
        parts.push_back(name.func_name);
        return prepare(access, std::move(parts), child, std::move(names));
    }
public:
    UnresolvedTVFAliases(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnresolvedUnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::vector<std::string> &name() const { return fields_.get<0>(); }
    const std::vector<std::string> &output_names() const { return fields_.get<1>(); }
    std::string node_name() const override { return "UnresolvedTVFAliases"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25) + ',' + child()->as_code(); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { UnresolvedUnaryNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const final { return {TreePattern::UNRESOLVED_TVF_ALIASES}; }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
