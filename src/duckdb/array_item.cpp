// Task-local lowering for Spark 4.0.1 GetArrayItem (29434ea766b0fc3c3bf6eaadb43a8f931133649e).
// Execution, casts and vectors remain DuckDB v2.0.0's invoke/list_extract/CASE.
#include "cspark/duckdb/semantic.hpp"
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <algorithm>

namespace cspark {
namespace d = duckdb;
namespace {
using Native = d::unique_ptr<d::Expression>;
Native constant(d::Value value) { return d::make_uniq<d::BoundConstantExpression>(std::move(value)); }
Native reference(const d::LogicalType &type, d::idx_t index) {
    return d::make_uniq<d::BoundReferenceExpression>(type, index);
}
Native is_null(Native value) {
    auto result = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
    result->GetChildrenMutable().push_back(std::move(value));
    return result;
}
// Match native lambda binding's scope boundary: locals in an already-bound
// lambda (and its function bind data) belong to that lambda's own input chunk.
void visit_input_references(d::Expression &expression, const std::function<void(d::BoundReferenceExpression &)> &action) {
    if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_LAMBDA) return;
    if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_REF) {
        action(expression.Cast<d::BoundReferenceExpression>());
        return;
    }
    d::ExpressionIterator::EnumerateChildren(expression, [&](d::unique_ptr<d::Expression> &child) {
        visit_input_references(*child, action);
    });
}
Native invoke(d::Connection &connection, Native body, d::vector<Native> arguments) {
    const auto count = arguments.size();
    auto lambda = d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA, d::LogicalType::LAMBDA,
        std::move(body), count);
    arguments.insert(arguments.begin(), std::move(lambda));
    return bind_native_scalar(connection, "main", "invoke", std::move(arguments));
}
}
Native bind_native_array_item(d::Connection &connection, Native array, Native ordinal,
    const std::vector<d::LogicalType> &input_types, bool fail_on_error) {
    if (!array || !ordinal) throw std::invalid_argument("native array item input is missing");
    const auto array_type = array->GetReturnType();
    const auto element_type = array_type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(array_type) :
        array_type.id() == d::LogicalTypeId::ARRAY ? d::ArrayType::GetChildType(array_type) :
        throw std::invalid_argument("native array item requires LIST/ARRAY");
    if (!ordinal->GetReturnType().IsIntegral()) throw std::invalid_argument("native array item requires integral ordinal");

    // Only column references cross the outer lambda boundary eagerly. The
    // ordinal computation itself stays under the non-NULL-array CASE branch.
    std::vector<d::idx_t> captures;
    visit_input_references(*ordinal, [&](d::BoundReferenceExpression &ref) {
        const auto index = ref.Index();
        if (index >= input_types.size() || !ref.GetReturnType().EqualsIncludingCollation(input_types[index]))
            throw std::invalid_argument("native array item ordinal reference differs from input layout");
        if (std::find(captures.begin(), captures.end(), index) == captures.end()) captures.push_back(index);
    });
    visit_input_references(*ordinal, [&](d::BoundReferenceExpression &ref) {
        const auto position = std::find(captures.begin(), captures.end(), ref.Index()) - captures.begin();
        ref.IndexMutable() = captures.size() - 1 - position;
    });

    // DuckDB invoke parameter slots are reversed: invoke(lambda, array, index)
    // supplies index at slot 0 and array at slot 1. These are references to
    // already-computed vectors, never copies of the original expressions.
    const auto arr = [&] { return reference(array_type, 1); };
    const auto idx = [&] { return reference(d::LogicalType::BIGINT, 0); };
    const auto length = [&] {
        d::vector<Native> arguments;
        arguments.push_back(arr());
        return bind_native_scalar(connection, "main", "array_length", std::move(arguments));
    };
    auto negative = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN,
        idx(), constant(d::Value::BIGINT(0)));
    auto beyond_end = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHANOREQUALTO, idx(), length());
    auto invalid = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR,
        std::move(negative), std::move(beyond_end));
    Native failure = constant(d::Value(element_type));
    if (fail_on_error) {
        d::vector<Native> message;
        message.push_back(constant(d::Value("INVALID_ARRAY_INDEX: index ")));
        message.push_back(bind_native_cast(connection, idx(), d::LogicalType::VARCHAR));
        message.push_back(constant(d::Value(" length ")));
        message.push_back(bind_native_cast(connection, length(), d::LogicalType::VARCHAR));
        d::vector<Native> arguments;
        arguments.push_back(bind_native_scalar(connection, "main", "concat", std::move(message)));
        failure = bind_native_cast(connection, bind_native_scalar(connection, "main", "error", std::move(arguments)), element_type);
    }
    d::vector<Native> add;
    add.push_back(idx()); add.push_back(constant(d::Value::BIGINT(1)));
    d::vector<Native> extract;
    extract.push_back(arr());
    extract.push_back(bind_native_scalar(connection, "main", "+", std::move(add), true));
    auto valid_value = bind_native_scalar(connection, "main", "list_extract", std::move(extract));
    Native body = d::make_uniq<d::BoundCaseExpression>(std::move(invalid), std::move(failure), std::move(valid_value));
    body = d::make_uniq<d::BoundCaseExpression>(is_null(idx()), constant(d::Value(element_type)), std::move(body));
    d::vector<Native> inner_arguments;
    inner_arguments.push_back(reference(array_type, captures.size()));
    inner_arguments.push_back(bind_native_cast(connection, std::move(ordinal), d::LogicalType::BIGINT));
    auto inner = invoke(connection, std::move(body), std::move(inner_arguments));
    Native outer = d::make_uniq<d::BoundCaseExpression>(is_null(reference(array_type, captures.size())),
        constant(d::Value(element_type)), std::move(inner));
    d::vector<Native> outer_arguments;
    outer_arguments.push_back(std::move(array));
    for (auto index : captures) outer_arguments.push_back(reference(input_types[index], index));
    return invoke(connection, std::move(outer), std::move(outer_arguments));
}
} // namespace cspark
