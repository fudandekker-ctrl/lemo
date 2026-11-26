// Native binding adaptation of Spark 4.0.1 array transform/filter contracts.
// Fixed DuckDB 2.0.0 owns list execution, captures, index vectors and memory.
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/common/enums/dialect_compatibility_mode.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>

namespace lemo {
namespace d = duckdb;
int32_t native_expression_dialect(d::Connection &connection) {
    return static_cast<int32_t>(d::Settings::Get<d::DialectCompatibilityModeSetting>(*connection.context));
}
d::unique_ptr<d::Expression> bind_native_zero_based_lambda_index(d::Connection &connection, d::idx_t ordinal) {
    d::unique_ptr<d::Expression> index = d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::BIGINT, ordinal);
    if (d::Settings::Get<d::DialectCompatibilityModeSetting>(*connection.context) != d::DialectCompatibilityMode::SPARK) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(std::move(index));
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        index = bind_native_scalar(connection, "main", "-", std::move(arguments), true);
    }
    return bind_native_cast(connection, std::move(index), d::LogicalType::INTEGER);
}
namespace {
void validate_lambda_body(d::Expression &body, const std::vector<d::LogicalType> &slots) {
    const auto validate = [&](const auto &self, d::Expression &expression) -> void {
        if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_LAMBDA) return;
        if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_REF) {
            const auto &reference = expression.Cast<d::BoundReferenceExpression>();
            if (reference.Index() >= slots.size() || !reference.GetReturnType().EqualsIncludingCollation(slots[reference.Index()]))
                throw std::invalid_argument("native lambda body reference differs from parameter/capture layout");
            return;
        }
        d::ExpressionIterator::EnumerateChildren(expression, [&](d::unique_ptr<d::Expression> &child) { self(self, *child); });
    };
    validate(validate, body);
}
d::unique_ptr<d::Expression> bind_list_lambda(d::Connection &connection, const char *name,
    d::unique_ptr<d::Expression> argument, d::unique_ptr<d::Expression> body, d::idx_t parameter_count,
    d::vector<d::unique_ptr<d::Expression>> captures) {
    if (!argument || !body || parameter_count < 1 || parameter_count > 2)
        throw std::invalid_argument("invalid native list lambda definition");
    const auto input_type = argument->GetReturnType().id();
    if (input_type != d::LogicalTypeId::LIST && input_type != d::LogicalTypeId::ARRAY)
        throw std::invalid_argument("native list lambda argument requires LIST/ARRAY");
    for (const auto &capture : captures) if (!capture) throw std::invalid_argument("null native lambda capture");
    std::vector<d::LogicalType> slots;
    if (parameter_count == 2) slots.push_back(d::LogicalType::BIGINT);
    slots.push_back(input_type == d::LogicalTypeId::LIST ? d::ListType::GetChildType(argument->GetReturnType()) : d::ArrayType::GetChildType(argument->GetReturnType()));
    for (const auto &capture : captures) slots.push_back(capture->GetReturnType());
    validate_lambda_body(*body, slots);
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(std::move(argument));
    arguments.push_back(d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA, d::LogicalType::LAMBDA,
        std::move(body), parameter_count));
    auto result = bind_native_scalar(connection, "main", name, std::move(arguments));
    if (result->GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION)
        throw std::logic_error("native list lambda binding lost function expression");
    auto &function = result->Cast<d::BoundFunctionExpression>();
    for (auto &capture : captures) function.GetChildrenMutable().push_back(std::move(capture));
    return result;
}
} // namespace
d::unique_ptr<d::Expression> bind_native_list_transform(d::Connection &connection,
    d::unique_ptr<d::Expression> argument, d::unique_ptr<d::Expression> body, d::idx_t parameter_count,
    d::vector<d::unique_ptr<d::Expression>> captures) {
    return bind_list_lambda(connection, "list_transform", std::move(argument), std::move(body),
        parameter_count, std::move(captures));
}
d::unique_ptr<d::Expression> bind_native_list_filter(d::Connection &connection,
    d::unique_ptr<d::Expression> argument, d::unique_ptr<d::Expression> predicate, d::idx_t parameter_count,
    d::vector<d::unique_ptr<d::Expression>> captures) {
    // A filter changes cardinality. A fixed native ARRAY cannot retain its
    // declared length, even though DuckDB can implicitly cast it to LIST.
    if (!argument || argument->GetReturnType().id() != d::LogicalTypeId::LIST)
        throw std::invalid_argument("native list filter requires variable-length LIST input");
    if (!predicate || !predicate->GetReturnType().EqualsIncludingCollation(d::LogicalType::BOOLEAN))
        throw std::invalid_argument("native list filter requires a BOOLEAN lambda predicate");
    const auto type = argument->GetReturnType();
    auto result = bind_list_lambda(connection, "list_filter", std::move(argument), std::move(predicate),
        parameter_count, std::move(captures));
    if (!result->GetReturnType().EqualsIncludingCollation(type))
        throw std::invalid_argument("native list filter changed its input element type");
    return result;
}
d::unique_ptr<d::Expression> bind_native_list_exists(d::Connection &connection,
    d::unique_ptr<d::Expression> argument, d::unique_ptr<d::Expression> predicate, bool three_valued,
    d::vector<d::unique_ptr<d::Expression>> captures) {
    if (!argument || !predicate || !predicate->GetReturnType().EqualsIncludingCollation(d::LogicalType::BOOLEAN))
        throw std::invalid_argument("native list exists requires an argument and BOOLEAN predicate");
    const auto type = argument->GetReturnType();
    if (type.id() != d::LogicalTypeId::LIST && type.id() != d::LogicalTypeId::ARRAY)
        throw std::invalid_argument("native list exists requires LIST/ARRAY input");
    // Fixed DuckDB 2.0.0 ListReduceBind accepts a BOOLEAN initial/return type
    // independent of the element type. Its physical slots are [element,
    // accumulator,captures...], with no index parameter in this adaptation.
    std::vector<d::LogicalType> slots{
        type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(type) : d::ArrayType::GetChildType(type),
        d::LogicalType::BOOLEAN};
    for (const auto &capture : captures) {
        if (!capture) throw std::invalid_argument("null native exists lambda capture");
        slots.push_back(capture->GetReturnType());
    }
    validate_lambda_body(*predicate, slots);
    if (!three_valued) {
        auto coalesce = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, d::LogicalType::BOOLEAN);
        coalesce->GetChildrenMutable().push_back(std::move(predicate));
        coalesce->GetChildrenMutable().push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false)));
        predicate = std::move(coalesce);
    }
    auto combined = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR);
    combined->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::BOOLEAN, 1));
    combined->GetChildrenMutable().push_back(std::move(predicate));
    // A TRUE accumulator skips the actual predicate, including failures and
    // volatile calls in later elements. UNKNOWN keeps looking for TRUE.
    // The input list and every reached predicate occur once in this tree.
    auto body = d::make_uniq<d::BoundCaseExpression>(
        d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::BOOLEAN, 1),
        d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true)), std::move(combined));
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(std::move(argument));
    arguments.push_back(d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA, d::LogicalType::LAMBDA,
        std::move(body), 2));
    // Empty input returns FALSE; a NULL container stays NULL in ListReduce.
    arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false)));
    auto result = bind_native_scalar(connection, "main", "list_reduce", std::move(arguments));
    if (result->GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION ||
        !result->GetReturnType().EqualsIncludingCollation(d::LogicalType::BOOLEAN))
        throw std::invalid_argument("native list exists lost its BOOLEAN reduce binding");
    auto &function = result->Cast<d::BoundFunctionExpression>();
    for (auto &capture : captures) function.GetChildrenMutable().push_back(std::move(capture));
    return result;
}
} // namespace lemo
