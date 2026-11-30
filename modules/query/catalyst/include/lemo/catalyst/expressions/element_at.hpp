// C++ adaptation of Spark 4.0.1 collectionOperations.scala ElementAt,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Local computation belongs to DuckDB.
#pragma once
#include "lemo/catalyst/expressions/expects_input_types.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/support_query_context.hpp"

namespace lemo::catalyst {
class ElementAt final : public SupportQueryContextExpression<ImplicitCastInputTypesExpression<BinaryExpression>> {
    using Base = SupportQueryContextExpression<ImplicitCastInputTypesExpression<BinaryExpression>>;
    using Fields = PlanningFields<cppgc::Member<const Literal>, bool>;
    struct GCArgs { PreparedOrigin origin; BinaryLike<Expression>::PreparedChildren children; PreparedQueryContext context; Fields fields; };
    friend struct NodeFactory<ElementAt>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Ptr, PlanningBorrow<const Literal> = {},
        std::optional<bool> = {});
public:
    ElementAt(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.origin), std::move(args.children), std::move(args.context)), fields_(std::move(args.fields)) {}
    // Like the source Option[Literal], this parameter is not a binary child.
    PlanningBorrow<const Literal> default_value() const { return CurrentAccess::get().local(fields_.get<0>()); }
    PlanningBorrow<const Literal> default_value_out_of_bound() const { return default_value(); }
    bool fail_on_error() const { return fields_.get<1>(); }
    InputTypes input_types() const override;
    TypeCheckResult check_input_data_types() const override;
    duckdb::LogicalType data_type() const override;
    TypeAnnotationsPtr type_annotations() const override;
    bool nullable() const override;
    bool null_intolerant() const override { return true; }
    bool throwable() const override { return true; }
    std::shared_ptr<const QueryContext> init_query_context() const override;
    std::string node_name() const override { return "ElementAt"; }
    std::string pretty_name() const override { return "element_at"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    std::string sql() const override { return "element_at(" + left()->sql() + ", " + right()->sql() + ")"; }
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
private:
    const Fields fields_;
};
} // namespace lemo::catalyst
