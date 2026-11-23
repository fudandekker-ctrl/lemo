// C++ adaptation of Apache Spark 4.0.1, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// optimizer/NormalizeFloatingNumbers.scala:189-235.
#pragma once
#include "cspark/catalyst/expressions/expects_input_types.hpp"
#include "cspark/catalyst/expressions/native_callable.hpp"
namespace cspark::catalyst {
// The native backend owns normalization. This interface has no value evaluator.
class NativeNormalizeNaNAndZeroDefinition : public NativeScalarFunction {};
class NormalizeNaNAndZero final : public InputTypesExpression<UnaryExpression> {
public:
    using Definition = std::shared_ptr<const NativeNormalizeNaNAndZeroDefinition>;
    explicit NormalizeNaNAndZero(Ptr child, Definition function = {})
        : InputTypesExpression(std::move(child)), function_(std::move(function)) {}
    const Definition &function() const { return function_; }
    std::shared_ptr<const NormalizeNaNAndZero> with_native_definition(Definition) const;
    bool binding_matches_input() const;
    duckdb::LogicalType data_type() const override { return child()->data_type(); }
    TypeAnnotationsPtr type_annotations() const override { return child()->type_annotations(); }
    bool nullable() const override { return child()->nullable(); }
    bool deterministic() const override;
    bool foldable() const override;
    bool throwable() const override;
    InputTypes input_types() const override {
        return {NativeInputType::one_of({NativeInputType::exact(duckdb::LogicalType::FLOAT),
            NativeInputType::exact(duckdb::LogicalType::DOUBLE)})};
    }
    TypeCheckResult check_input_data_types() const override;
    std::string node_name() const override { return "NormalizeNaNAndZero"; }
    std::string arg_string(size_t fields) const override { return child()->simple_string(fields); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {{"child",child()->to_json()},
        {"nativeBound",binding_matches_input()?"true":"false"}}; }
protected:
    Ptr copy_with_children(Children) const override;
    bool same_parameters(const Expression &) const override;
    size_t parameter_hash() const override { return function_?function_->hash_code():0; }
private:
    const Definition function_;
};
} // namespace cspark::catalyst
