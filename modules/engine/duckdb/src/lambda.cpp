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
#include <duckdb/function/cast/cast_function_set.hpp>

namespace lemo {
namespace d = duckdb;
int32_t native_expression_dialect(d::Connection &connection) {
    return static_cast<int32_t>(d::Settings::Get<d::DialectCompatibilityModeSetting>(*connection.context));
}
NativeLambdaIndex resolve_native_zero_based_lambda_index(d::Connection &connection, d::idx_t ordinal) {
    d::unique_ptr<d::Expression> index = d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::BIGINT, ordinal);
    // DuckDB LambdaExecuteInfo supplies BIGINT child_idx + index_offset.
    // An unknown offset cannot safely be treated as one-based.
    switch (d::Settings::Get<d::DialectCompatibilityModeSetting>(*connection.context)) {
    case d::DialectCompatibilityMode::SPARK:
        return {bind_native_cast(connection, std::move(index), d::LogicalType::INTEGER), LambdaIndexAdapter::Direct};
    case d::DialectCompatibilityMode::NONE: {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(std::move(index));
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        index = bind_native_scalar(connection, "main", "-", std::move(arguments), true);
        return {bind_native_cast(connection, std::move(index), d::LogicalType::INTEGER), LambdaIndexAdapter::SubtractOne};
    }
    }
    throw std::invalid_argument("unsupported native lambda index base");
}
d::unique_ptr<d::Expression> bind_native_zero_based_lambda_index(d::Connection &connection, d::idx_t ordinal) {
    return resolve_native_zero_based_lambda_index(connection, ordinal).expression;
}
namespace {
d::LogicalType unnamed_fold_type(const d::LogicalType &type) {
    if (type.HasAlias() || type.HasExtensionInfo()) return type;
    if (d::StructType::IsStruct(type)) {
        d::vector<d::LogicalType> children;
        for (size_t i = 0; i < d::StructType::GetChildCount(type); ++i)
            children.push_back(unnamed_fold_type(d::StructType::GetChildType(type, i)));
        return d::LogicalType::TUPLE(std::move(children));
    }
    if (type.id() == d::LogicalTypeId::LIST) return d::LogicalType::LIST(unnamed_fold_type(d::ListType::GetChildType(type)));
    if (type.id() == d::LogicalTypeId::ARRAY)
        return d::LogicalType::ARRAY(unnamed_fold_type(d::ArrayType::GetChildType(type)), d::ArrayType::GetSize(type));
    if (type.id() == d::LogicalTypeId::MAP)
        return d::LogicalType::MAP(unnamed_fold_type(d::MapType::KeyType(type)), unnamed_fold_type(d::MapType::ValueType(type)));
    return type;
}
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
d::unique_ptr<d::Expression> bind_native_list_sort(d::Connection &connection,
    d::unique_ptr<d::Expression> argument, d::unique_ptr<d::Expression> comparator,
    d::vector<d::unique_ptr<d::Expression>> captures) {
    if (!argument || !comparator || !comparator->GetReturnType().EqualsIncludingCollation(d::LogicalType::INTEGER))
        throw std::invalid_argument("native comparator sort requires an argument and INTEGER comparator");
    const auto original = argument->GetReturnType();
    if (original.id() != d::LogicalTypeId::LIST && original.id() != d::LogicalTypeId::ARRAY)
        throw std::invalid_argument("native comparator sort requires LIST/ARRAY input");
    const auto element = original.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(original) :
        d::ArrayType::GetChildType(original);
    const auto list_type = d::LogicalType::LIST(element);
    if (original.id() == d::LogicalTypeId::ARRAY) {
        connection.context->RunFunctionInTransaction([&] {
            auto &casts = d::CastFunctionSet::Get(*connection.context);
            if (casts.CanOverrideDefaultCast(original, list_type) || casts.CanOverrideDefaultCast(list_type, original))
                throw std::invalid_argument("native comparator sort requires builtin ARRAY/LIST representation casts");
        });
        argument = bind_native_cast(connection, std::move(argument), list_type);
    }
    std::vector<d::LogicalType> slots{element, element};
    for (const auto &capture : captures) {
        if (!capture) throw std::invalid_argument("null native sort capture");
        slots.push_back(capture->GetReturnType());
    }
    validate_lambda_body(*comparator, slots);
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(std::move(argument));
    arguments.push_back(d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA,
        d::LogicalType::LAMBDA, std::move(comparator), 2));
    auto result = bind_native_scalar(connection, "main", "list_sort_lambda", std::move(arguments));
    if (result->GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION ||
        !result->GetReturnType().EqualsIncludingCollation(list_type))
        throw std::invalid_argument("native comparator sort changed its input element type");
    for (auto &capture : captures) result->Cast<d::BoundFunctionExpression>().GetChildrenMutable().push_back(std::move(capture));
    if (original.id() == d::LogicalTypeId::ARRAY) result = bind_native_cast(connection, std::move(result), original);
    return result;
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
    d::unique_ptr<d::Expression> argument, d::unique_ptr<d::Expression> predicate,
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
d::unique_ptr<d::Expression> bind_native_list_for_all(d::Connection &connection,
    d::unique_ptr<d::Expression> argument, d::unique_ptr<d::Expression> predicate,
    d::vector<d::unique_ptr<d::Expression>> captures) {
    if (!predicate || !predicate->GetReturnType().EqualsIncludingCollation(d::LogicalType::BOOLEAN))
        throw std::invalid_argument("native list forall requires a BOOLEAN predicate");
    auto negate = [](d::unique_ptr<d::Expression> value) {
        auto result = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_NOT, d::LogicalType::BOOLEAN);
        result->GetChildrenMutable().push_back(std::move(value));
        return result;
    };
    // De Morgan preserves Spark's UNKNOWN state and stops predicate evaluation
    // after the first FALSE. An empty input returns TRUE; NULL stays NULL.
    return negate(bind_native_list_exists(connection, std::move(argument), negate(std::move(predicate)),
        std::move(captures)));
}
d::unique_ptr<d::Expression> bind_native_list_fold(d::Connection &connection,
    d::unique_ptr<d::Expression> argument, d::unique_ptr<d::Expression> initial,
    d::unique_ptr<d::Expression> merge, d::vector<d::unique_ptr<d::Expression>> captures) {
    if (!argument || !initial || !merge)
        throw std::invalid_argument("native list fold requires argument, initial and merge definitions");
    const auto type = argument->GetReturnType();
    if (type.id() != d::LogicalTypeId::LIST && type.id() != d::LogicalTypeId::ARRAY)
        throw std::invalid_argument("native list fold requires LIST/ARRAY input");
    const auto result_type = initial->GetReturnType();
    if (!result_type.EqualsIncludingCollation(merge->GetReturnType())) {
        const auto shape = unnamed_fold_type(result_type);
        if (!shape.EqualsIncludingCollation(unnamed_fold_type(merge->GetReturnType())))
            throw std::invalid_argument("native list fold has incompatible initial and merge structures");
        // Fixed StructBoundCastData maps by position when either side is
        // unnamed. Use that path at every nested STRUCT, including LIST/MAP
        // children; a direct named-to-named cast could reorder/drop fields.
        merge = bind_native_cast(connection, std::move(merge), shape);
        merge = bind_native_cast(connection, std::move(merge), result_type);
    }
    std::vector<d::LogicalType> slots{
        type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(type) : d::ArrayType::GetChildType(type),
        result_type};
    for (const auto &capture : captures) {
        if (!capture) throw std::invalid_argument("null native fold capture");
        slots.push_back(capture->GetReturnType());
    }
    validate_lambda_body(*merge, slots);
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(std::move(argument));
    arguments.push_back(d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA,
        d::LogicalType::LAMBDA, std::move(merge), 2));
    arguments.push_back(std::move(initial));
    auto result = bind_native_scalar(connection, "main", "list_reduce", std::move(arguments));
    if (result->GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION ||
        !result->GetReturnType().EqualsIncludingCollation(result_type))
        throw std::invalid_argument("native list fold changed its accumulator type");
    for (auto &capture : captures) result->Cast<d::BoundFunctionExpression>().GetChildrenMutable().push_back(std::move(capture));
    return result;
}
d::unique_ptr<d::Expression> bind_native_lambda_invoke(d::Connection &connection,
    d::unique_ptr<d::Expression> argument, d::unique_ptr<d::Expression> body,
    d::vector<d::unique_ptr<d::Expression>> captures) {
    if (!argument || !body) throw std::invalid_argument("native invoke requires an argument and body");
    std::vector<d::LogicalType> slots{argument->GetReturnType()};
    for (const auto &capture : captures) {
        if (!capture) throw std::invalid_argument("null native invoke capture");
        slots.push_back(capture->GetReturnType());
    }
    validate_lambda_body(*body, slots);
    const auto result_type = body->GetReturnType();
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA,
        d::LogicalType::LAMBDA, std::move(body), 1));
    arguments.push_back(std::move(argument));
    auto result = bind_native_scalar(connection, "main", "invoke", std::move(arguments));
    if (result->GetExpressionClass() != d::ExpressionClass::BOUND_FUNCTION ||
        !result->GetReturnType().EqualsIncludingCollation(result_type))
        throw std::invalid_argument("native invoke changed its lambda result type");
    for (auto &capture : captures) result->Cast<d::BoundFunctionExpression>().GetChildrenMutable().push_back(std::move(capture));
    return result;
}
} // namespace lemo
