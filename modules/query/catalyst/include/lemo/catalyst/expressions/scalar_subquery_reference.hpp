// Spark 4.0.1 MergeScalarSubqueries.scala ScalarSubqueryReference; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/unevaluable.hpp"
#include "lemo/catalyst/expressions/expr_id.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
namespace lemo::catalyst {
// Temporary reference within one MergeScalarSubqueries invocation. It is not
// a runtime scalar result, a new expression scope or a persistent cache handle.
class ScalarSubqueryReference final : public UnevaluableExpression<LeafExpression> {
    using Fields = PlanningFields<int32_t, int32_t, QualifiedNative<AnnotatedType>, ExprId>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct NodeFactory<ScalarSubqueryReference>;
    static GCArgs prepare(PlanningOwnerAccess &access, int32_t subquery, int32_t header,
            AnnotatedType type, ExprId id) {
        auto origin = capture_origin();
        auto children = LeafLike<Expression>::prepare_children(access, {});
        return {std::move(origin), std::move(children), Fields({subquery, header, qualify_native(std::move(type)), id})};
    }
public:
    ScalarSubqueryReference(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnevaluableExpression<LeafExpression>(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    int32_t subquery_index() const { return fields_.get<0>(); }
    int32_t header_index() const { return fields_.get<1>(); }
    const AnnotatedType &original_type() const { return fields_.get<2>().get(); }
    ExprId expr_id() const { return fields_.get<3>(); }
    duckdb::LogicalType data_type() const override { return original_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return original_type().annotations; }
    bool nullable() const override { return true; }
    std::string node_name() const override { return "ScalarSubqueryReference"; }
    std::string arg_string(int32_t) const override {
        return std::to_string(subquery_index()) + ", " + std::to_string(header_index()) + ", " + data_type().ToString() + ", " + std::to_string(expr_id().id);
    }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { UnevaluableExpression<LeafExpression>::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("ScalarSubqueryReference is a leaf");
        auto access = CurrentAccess::get();
        return NodeFactory<ScalarSubqueryReference>::make(access, subquery_index(), header_index(), original_type(), expr_id());
    }
    bool same_parameters(const Expression &other) const override {
        const auto &reference = static_cast<const ScalarSubqueryReference &>(other);
        return subquery_index() == reference.subquery_index() && header_index() == reference.header_index() &&
            original_type() == reference.original_type() && expr_id() == reference.expr_id();
    }
    size_t parameter_hash() const override {
        return size_t(subquery_index()) ^ (size_t(header_index()) << 1) ^ data_type().Hash() ^
            type_annotations_hash(type_annotations()) ^ expr_id().hash_code();
    }
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::SCALAR_SUBQUERY_REFERENCE}; }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
