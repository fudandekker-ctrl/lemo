// C++ adaptation of Apache Spark 4.0.1, commit
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e,
// optimizer/NormalizeFloatingNumbers.scala:189-235. Native computation only.
#include "cspark/catalyst/expressions/normalize_nan_and_zero.hpp"
namespace cspark::catalyst {
execution::PlanningBorrow<const NormalizeNaNAndZero> NormalizeNaNAndZero::with_native_definition(Definition function) const {
    auto access = execution::CurrentAccess::get();
    auto result=CurrentOrigin::with_origin(origin(), [&] {
        return NodeFactory<NormalizeNaNAndZero>::make(access, child(),std::move(function));
    });
    result->copy_tags_from(*this);
    return result;
}
bool NormalizeNaNAndZero::binding_matches_input() const {
    if (!this->function() || !child()->resolved()) return false;
    const AnnotatedType input(child()->data_type(),child()->type_annotations());
    if (input.annotations || input.native_type.HasAlias() ||
        (input.native_type != duckdb::LogicalType::FLOAT && input.native_type != duckdb::LogicalType::DOUBLE)) return false;
    const auto arguments=this->function()->input_types();
    return arguments.size()==1 && arguments[0]==input && this->function()->result_type()==input;
}
bool NormalizeNaNAndZero::deterministic() const {
    return Expression::deterministic() && (!this->function() || this->function()->deterministic());
}
bool NormalizeNaNAndZero::foldable() const {
    return binding_matches_input() && deterministic() && child()->foldable();
}
bool NormalizeNaNAndZero::throwable() const {
    return !binding_matches_input() || this->function()->throwable() || child()->throwable();
}
TypeCheckResult NormalizeNaNAndZero::check_input_data_types() const {
    auto result=InputTypesExpression<UnaryExpression>::check_input_data_types();
    if (result.is_failure()) return result;
    if (!binding_matches_input()) return {TypeCheckResult::Kind::Failure,"NormalizeNaNAndZero requires a matching native definition",{}};
    return {};
}
Expression::Ptr NormalizeNaNAndZero::copy_with_children(Children children) const {
    auto access = execution::CurrentAccess::get();
    if (children.size()!=1) throw std::invalid_argument("NormalizeNaNAndZero requires one child");
    return NodeFactory<NormalizeNaNAndZero>::make(access, children[0],this->function());
}
bool NormalizeNaNAndZero::same_parameters(const Expression &other) const {
    const auto &that=static_cast<const NormalizeNaNAndZero &>(other);
    return (!this->function() && !that.function()) || (this->function() && that.function() && this->function()->equals(*that.function()));
}
} // namespace cspark::catalyst
