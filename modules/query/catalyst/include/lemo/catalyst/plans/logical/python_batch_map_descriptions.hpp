// Apache Spark 4.0.1 pythonLogicalOperators.scala:77–105; Apache-2.0.
// Fixed commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
namespace lemo::catalyst {
// Metadata view of fixed Spark 4.0.1 ResourceProfile used by LP Product fields.
// No scheduler, ID allocation, resource request snapshot or native RDD owner is created here.
class ResourceProfileDescription : public execution::PlanningHeapObject {
protected:
    explicit ResourceProfileDescription(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    // Implementations preserve source class/id/request equality; hashes may collide.
    virtual bool same_profile(const ResourceProfileDescription &) const = 0;
    virtual size_t profile_hash() const = 0;
};
class MapInPandas final : public UnaryNode {
    using Profile = PlanningBorrow<const ResourceProfileDescription>;
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const Expression>, StoredOutput, bool, cppgc::Member<const ResourceProfileDescription>> fields;
    };
    friend struct NodeFactory<MapInPandas>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Ptr function, Attributes output, Ptr child, bool barrier, Profile profile) {
        if (!function) throw std::invalid_argument("MapInPandas requires function expression");
        StoredOutput stored;
        for (auto attribute : output) {
            if (!attribute) throw std::invalid_argument("null MapInPandas output");
            stored.push_back(access.member(attribute));
        }
        return {capture_origin(), UnaryLike<LogicalPlan>::prepare_children(access, {std::move(child)}),
            {access.member(function), std::move(stored), barrier, access.member(profile)}};
    }
public:
    MapInPandas(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Expression::Ptr function_expr() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    bool is_barrier() const { return fields_.get<2>(); }
    Profile profile() const { return CurrentAccess::get().local(fields_.get<3>()); }
    AttributeSet produced_attributes() const override { const auto values = output(); return AttributeSet::from_expressions({values.begin(), values.end()}); }
    std::string node_name() const override { return "MapInPandas"; }
    std::string arg_string(int32_t limit) const override { return function_expr()->simple_string(limit) + ", isBarrier=" + (is_barrier() ? "true" : "false"); }
    std::string code_arguments() const override {
        std::string attributes = "[";
        for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->as_code(); }
        return function_expr()->as_code() + ',' + attributes + "]," + child()->as_code() + ',' + (is_barrier() ? "true" : "false") + ',' + profile_text();
    }
    JsonFields json_fields() const override {
        std::string attributes = "[";
        for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
        return {{"functionExpr", function_expr()->to_json()}, {"output", attributes + ']'}, {"child", child()->to_json()},
            {"isBarrier", is_barrier() ? "true" : "false"}, {"profile", profile_text()}};
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override {
        Expressions result{function_expr()}; const auto values = output(); result.insert(result.end(), values.begin(), values.end()); return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MapInPandas requires one child");
        auto access = CurrentAccess::get(); return NodeFactory<MapInPandas>::make(access, function_expr(), output(), children.front(), is_barrier(), profile());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != 1 + output().size()) throw std::invalid_argument("MapInPandas expression arity");
        auto access = CurrentAccess::get(); Attributes attributes;
        for (size_t i = 1; i < expressions.size(); ++i) {
            const auto attribute = access.cast<const Attribute>(expressions[i]);
            if (!attribute) throw std::invalid_argument("MapInPandas output requires Attribute");
            attributes.push_back(attribute);
        }
        return NodeFactory<MapInPandas>::make(access, expressions.front(), std::move(attributes), child(), is_barrier(), profile());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const MapInPandas &>(plan);
        if (is_barrier() != other.is_barrier() || bool(profile()) != bool(other.profile()) || output().size() != other.output().size()) return false;
        if (profile() && !profile()->same_profile(*other.profile())) return false;
        const auto left = expression_arguments(), right = other.expression_arguments();
        for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = is_barrier() ? 1 : 0;
        if (profile()) hash = hash * 31U + profile()->profile_hash();
        for (const auto &expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
        return hash;
    }
private:
    std::string profile_text() const { return profile() ? "{\"identity\":" + std::to_string(CurrentAccess::get().identity_hash(profile())) + '}' : "null"; }
    PlanningFields<cppgc::Member<const Expression>, StoredOutput, bool, cppgc::Member<const ResourceProfileDescription>> fields_;
};
class MapInArrow final : public UnaryNode {
    using Profile = PlanningBorrow<const ResourceProfileDescription>;
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        UnaryLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const Expression>, StoredOutput, bool, cppgc::Member<const ResourceProfileDescription>> fields;
    };
    friend struct NodeFactory<MapInArrow>;
    static GCArgs prepare(PlanningOwnerAccess &access, Expression::Ptr function, Attributes output, Ptr child, bool barrier, Profile profile) {
        if (!function) throw std::invalid_argument("MapInArrow requires function expression");
        StoredOutput stored;
        for (auto attribute : output) {
            if (!attribute) throw std::invalid_argument("null MapInArrow output");
            stored.push_back(access.member(attribute));
        }
        return {capture_origin(), UnaryLike<LogicalPlan>::prepare_children(access, {std::move(child)}),
            {access.member(function), std::move(stored), barrier, access.member(profile)}};
    }
public:
    MapInArrow(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Expression::Ptr function_expr() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    bool is_barrier() const { return fields_.get<2>(); }
    Profile profile() const { return CurrentAccess::get().local(fields_.get<3>()); }
    AttributeSet produced_attributes() const override { const auto values = output(); return AttributeSet::from_expressions({values.begin(), values.end()}); }
    std::string node_name() const override { return "MapInArrow"; }
    std::string arg_string(int32_t limit) const override { return function_expr()->simple_string(limit) + ", isBarrier=" + (is_barrier() ? "true" : "false"); }
    std::string code_arguments() const override {
        std::string attributes = "[";
        for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->as_code(); }
        return function_expr()->as_code() + ',' + attributes + "]," + child()->as_code() + ',' + (is_barrier() ? "true" : "false") + ',' + profile_text();
    }
    JsonFields json_fields() const override {
        std::string attributes = "[";
        for (const auto &attribute : output()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
        return {{"functionExpr", function_expr()->to_json()}, {"output", attributes + ']'}, {"child", child()->to_json()},
            {"isBarrier", is_barrier() ? "true" : "false"}, {"profile", profile_text()}};
    }
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override {
        Expressions result{function_expr()}; const auto values = output(); result.insert(result.end(), values.begin(), values.end()); return result;
    }
    Ptr copy_with_children(Children children) const override {
        if (children.size() != 1) throw std::invalid_argument("MapInArrow requires one child");
        auto access = CurrentAccess::get(); return NodeFactory<MapInArrow>::make(access, function_expr(), output(), children.front(), is_barrier(), profile());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (expressions.size() != 1 + output().size()) throw std::invalid_argument("MapInArrow expression arity");
        auto access = CurrentAccess::get(); Attributes attributes;
        for (size_t i = 1; i < expressions.size(); ++i) {
            const auto attribute = access.cast<const Attribute>(expressions[i]);
            if (!attribute) throw std::invalid_argument("MapInArrow output requires Attribute");
            attributes.push_back(attribute);
        }
        return NodeFactory<MapInArrow>::make(access, expressions.front(), std::move(attributes), child(), is_barrier(), profile());
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const MapInArrow &>(plan);
        if (is_barrier() != other.is_barrier() || bool(profile()) != bool(other.profile()) || output().size() != other.output().size()) return false;
        if (profile() && !profile()->same_profile(*other.profile())) return false;
        const auto left = expression_arguments(), right = other.expression_arguments();
        for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
        return true;
    }
    size_t parameter_hash() const override {
        size_t hash = is_barrier() ? 1 : 0;
        if (profile()) hash = hash * 31U + profile()->profile_hash();
        for (const auto &expression : expression_arguments()) hash = hash * 31U + expression->hash_code();
        return hash;
    }
private:
    std::string profile_text() const { return profile() ? "{\"identity\":" + std::to_string(CurrentAccess::get().identity_hash(profile())) + '}' : "null"; }
    PlanningFields<cppgc::Member<const Expression>, StoredOutput, bool, cppgc::Member<const ResourceProfileDescription>> fields_;
};
} // namespace lemo::catalyst
