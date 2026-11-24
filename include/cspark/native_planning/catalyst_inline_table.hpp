#pragma once
#include "cspark/catalyst/analysis/inline_table_backend.hpp"
#include "cspark/native_planning/planning_connection.hpp"
namespace cspark {
class NativeInlineTableEvaluator final : public catalyst::InlineTableEvaluator, public catalyst::InlineTableTypeCoercion {
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<NativePlanningConnection>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeInlineTableEvaluator>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, NativePlanningConnection);
    const NativePlanningConnection &connection_lease() const { return fields_.get<0>().get(); }
    std::shared_ptr<duckdb::Connection> connection() const { return connection_lease().get(); }
public:
    NativeInlineTableEvaluator(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : InlineTableEvaluator(access), InlineTableTypeCoercion(), fields_(std::move(args.fields)) {}
    execution::PlanningBorrow<const catalyst::LocalRelationData> evaluate(const catalyst::ResolvedInlineTable &) const override;
    bool evaluable(const catalyst::Expression::Ptr &) const override;
    std::optional<catalyst::AnnotatedType> common_type(const catalyst::Expression::Children &) const override;
    catalyst::Expression::Ptr cast(const catalyst::Expression::Ptr &, const catalyst::AnnotatedType &) const override;
    void Trace(cppgc::Visitor *visitor) const override { InlineTableEvaluator::Trace(visitor); InlineTableTypeCoercion::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
} // namespace cspark
