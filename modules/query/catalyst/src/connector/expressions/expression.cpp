// Spark 4.0.1 expressions.scala / GeneralScalarExpression.java value identities.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#include "lemo/catalyst/connector/expressions/expression.hpp"
#include "lemo/catalyst/connector/expressions/general_scalar_expression.hpp"
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <typeinfo>
namespace lemo::catalyst::connector {
bool expression_arrays_equal(const Expression::Children &left, const Expression::Children &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i)
        if (bool(left[i]) != bool(right[i]) || (left[i] && !left[i]->equals(*right[i]))) return false;
    return true;
}
size_t expression_array_hash(const Expression::Children &expressions) {
    size_t hash = 1;
    for (const auto &expression : expressions) hash = 31 * hash + (expression ? expression->hash_code() : 0);
    return hash;
}
bool FieldReference::equals(const Expression &other) const {
    const auto *reference = dynamic_cast<const FieldReference *>(&other);
    return reference && field_names() == reference->field_names();
}
size_t FieldReference::hash_code() const {
    size_t hash = 1;
    for (const auto &part : field_names()) hash = 31 * hash + std::hash<std::string>{}(part);
    return hash;
}
bool LiteralValue::equals(const Expression &other) const {
    const auto *literal = dynamic_cast<const LiteralValue *>(&other);
    return literal && data_type() == literal->data_type() &&
        duckdb::BoundConstantExpression(value()).Equals(duckdb::BoundConstantExpression(literal->value()));
}
size_t LiteralValue::hash_code() const {
    return 31 * size_t(duckdb::BoundConstantExpression(value()).Hash()) + type_annotations_hash(data_type().annotations);
}
bool SortValue::equals(const Expression &other) const {
    const auto *sort = dynamic_cast<const SortValue *>(&other);
    return sort && direction() == sort->direction() && null_ordering() == sort->null_ordering() &&
        expression()->equals(*sort->expression());
}
size_t SortValue::hash_code() const {
    return 31 * (31 * expression()->hash_code() + size_t(direction())) + size_t(null_ordering());
}
bool GeneralScalarExpression::equals(const Expression &other) const {
    if (typeid(*this) != typeid(other)) return false;
    const auto &scalar = static_cast<const GeneralScalarExpression &>(other);
    return name() == scalar.name() && expression_arrays_equal(children(), scalar.children());
}
size_t GeneralScalarExpression::hash_code() const {
    return 31 * std::hash<std::string>{}(name()) + expression_array_hash(children());
}
bool filter::PredicateValue::equals(const connector::Expression &other) const {
    if (typeid(*this) != typeid(other)) return false;
    const auto &predicate = static_cast<const PredicateValue &>(other);
    return name() == predicate.name() && expression_arrays_equal(children(), predicate.children());
}
size_t filter::PredicateValue::hash_code() const {
    return 31 * std::hash<std::string>{}(name()) + expression_array_hash(children());
}
} // namespace lemo::catalyst::connector
