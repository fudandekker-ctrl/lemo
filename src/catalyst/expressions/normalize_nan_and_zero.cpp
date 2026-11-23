// C++ adaptation of Apache Spark 4.0.1, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// optimizer/NormalizeFloatingNumbers.scala:189-235. Native computation only.
#include "cspark/catalyst/expressions/normalize_nan_and_zero.hpp"
namespace cspark::catalyst {
std::shared_ptr<const NormalizeNaNAndZero> NormalizeNaNAndZero::with_native_definition(Definition function) const {
    auto result=CurrentOrigin::with_origin(origin(), [&] {
        return std::make_shared<NormalizeNaNAndZero>(child(),std::move(function));
    });
    result->copy_tags_from(*this);
    return result;
}
bool NormalizeNaNAndZero::binding_matches_input() const {
    if (!function_ || !child()->resolved()) return false;
    const AnnotatedType input(child()->data_type(),child()->type_annotations());
    if (input.annotations || input.native_type.HasAlias() ||
        (input.native_type != duckdb::LogicalType::FLOAT && input.native_type != duckdb::LogicalType::DOUBLE)) return false;
    const auto arguments=function_->input_types();
    return arguments.size()==1 && arguments[0]==input && function_->result_type()==input;
}
bool NormalizeNaNAndZero::deterministic() const {
    return Expression::deterministic() && (!function_ || function_->deterministic());
}
bool NormalizeNaNAndZero::foldable() const {
    return binding_matches_input() && deterministic() && child()->foldable();
}
bool NormalizeNaNAndZero::throwable() const {
    return !binding_matches_input() || function_->throwable() || child()->throwable();
}
TypeCheckResult NormalizeNaNAndZero::check_input_data_types() const {
    auto result=InputTypesExpression<UnaryExpression>::check_input_data_types();
    if (result.is_failure()) return result;
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure,"NormalizeNaNAndZero requires a matching native definition",{}};
    return {};
}
Expression::Ptr NormalizeNaNAndZero::copy_with_children(Children children) const {
    if (children.size()!=1) throw std::invalid_argument("NormalizeNaNAndZero requires one child");
    return std::make_shared<NormalizeNaNAndZero>(children[0],function_);
}
bool NormalizeNaNAndZero::same_parameters(const Expression &other) const {
    const auto &that=static_cast<const NormalizeNaNAndZero &>(other);
    return (!function_ && !that.function_) || (function_ && that.function_ && function_->equals(*that.function_));
}
} // namespace cspark::catalyst
