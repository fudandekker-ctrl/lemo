// Spark 4.0.1 v2ResolutionPlans.scala:106–116/200, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/catalog/table_change.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::catalyst {
class FieldPosition : public UnevaluableExpression<LeafExpression> {
    using Base = UnevaluableExpression<LeafExpression>;
protected:
    struct GCArgs { PreparedOrigin origin; LeafLike<Expression>::PreparedChildren children; std::tuple<cppgc::Member<const TableChange::ColumnPosition>> fields; };
    static GCArgs prepare_fields(PlanningOwnerAccess &access, TableChange::ColumnPosition::Ptr position) {
        if (!position) throw std::invalid_argument("missing FieldPosition metadata");
        return {capture_origin(), LeafLike<Expression>::prepare_children(access, {}), {access.member(position)}};
    }
    FieldPosition(PlanningOwnerAccess &access, GCArgs &&args) noexcept : Base(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    virtual Ptr rebuild() const = 0;
public:
    auto position() const { return CurrentAccess::get().local(fields_.get<0>()); }
    duckdb::LogicalType data_type() const override { throw CatalystInternalError("FieldPosition.dataType should not be called.", origin()); }
    bool nullable() const override { throw CatalystInternalError("FieldPosition.nullable should not be called.", origin()); }
    std::string position_text() const {
        auto access = CurrentAccess::get();
        if (access.cast<const TableChange::First>(position())) return "{\"kind\":\"first\"}";
        if (const auto after = access.cast<const TableChange::After>(position())) return "{\"kind\":\"after\",\"column\":" + quote_json(after->column()) + '}';
        return "{\"identity\":" + std::to_string(access.identity_hash(position())) + '}';
    }
    std::string arg_string(int32_t) const override { return position_text(); }
    std::string code_arguments() const override { return position_text(); }
    JsonFields json_fields() const override { return {{"position", position_text()}}; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children children) const override { if (!children.empty()) throw std::invalid_argument("FieldPosition is a leaf expression"); return rebuild(); }
    bool same_parameters(const Expression &expression) const override { return position()->equals(*static_cast<const FieldPosition &>(expression).position()); }
    size_t parameter_hash() const override { return position()->hash_code(); }
private: PlanningFields<cppgc::Member<const TableChange::ColumnPosition>> fields_;
};
class UnresolvedFieldPosition final : public FieldPosition {
    friend struct NodeFactory<UnresolvedFieldPosition>;
    static GCArgs prepare(PlanningOwnerAccess &access, TableChange::ColumnPosition::Ptr position) { return prepare_fields(access, position); }
public:
    UnresolvedFieldPosition(PlanningOwnerAccess &access, GCArgs &&args) noexcept : FieldPosition(access, std::move(args)) {}
    bool resolved() const override { return false; }
    std::string node_name() const override { return "UnresolvedFieldPosition"; }
protected: Ptr rebuild() const override { auto access = CurrentAccess::get(); return NodeFactory<UnresolvedFieldPosition>::make(access, position()); }
};
class ResolvedFieldPosition final : public FieldPosition {
    friend struct NodeFactory<ResolvedFieldPosition>;
    static GCArgs prepare(PlanningOwnerAccess &access, TableChange::ColumnPosition::Ptr position) { return prepare_fields(access, position); }
public:
    ResolvedFieldPosition(PlanningOwnerAccess &access, GCArgs &&args) noexcept : FieldPosition(access, std::move(args)) {}
    std::string node_name() const override { return "ResolvedFieldPosition"; }
protected: Ptr rebuild() const override { auto access = CurrentAccess::get(); return NodeFactory<ResolvedFieldPosition>::make(access, position()); }
};
} // namespace lemo::catalyst
