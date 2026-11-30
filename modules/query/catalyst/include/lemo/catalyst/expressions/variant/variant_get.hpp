// Spark 4.0.1 variantExpressions.scala VariantGet AST, fixed 29434ea; Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/expression.hpp"
#include "lemo/catalyst/expressions/struct_field.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
namespace lemo::catalyst::variant {
// AST only. Variant decoding/casting and constant folding remain DuckDB work.
class VariantGet final : public BinaryExpression {
    using Fields = PlanningFields<QualifiedNative<AnnotatedType>, bool, std::optional<std::string>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct catalyst::NodeFactory<VariantGet>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr, Ptr, AnnotatedType, bool, std::optional<std::string> = {});
public:
    VariantGet(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BinaryExpression(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    Ptr child() const { return left(); }
    Ptr path() const { return right(); }
    const AnnotatedType &target_type() const { return fields_.get<0>().get(); }
    bool fail_on_error() const { return fields_.get<1>(); }
    const std::optional<std::string> &time_zone_id() const { return fields_.get<2>(); }
    PlanningBorrow<const VariantGet> with_time_zone(std::string) const;
    duckdb::LogicalType data_type() const override { return target_type().native_type; }
    TypeAnnotationsPtr type_annotations() const override { return target_type().annotations; }
    bool nullable() const override { return true; }
    bool null_intolerant() const override { return true; }
    bool foldable() const override { return child()->foldable() && path()->foldable(); }
    bool throwable() const override { return true; }
    bool resolved() const override { return children_resolved() && time_zone_id() && check_input_data_types().is_success(); }
    TypeCheckResult check_input_data_types() const override;
    static bool check_data_type(const duckdb::LogicalType &, bool allow_structs_and_maps = true);
    std::string pretty_name() const override { return fail_on_error() ? "variant_get" : "try_variant_get"; }
    std::string node_name() const override { return "VariantGet"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"failOnError", fail_on_error() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { BinaryExpression::Trace(visitor); fields_.Trace(visitor); }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override;
    std::vector<TreePattern> node_patterns() const override { return {TreePattern::VARIANT_GET}; }
private:
    const Fields fields_;
};
} // namespace lemo::catalyst::variant
