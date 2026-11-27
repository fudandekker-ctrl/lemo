// Source: Spark 4.0.1 ElementAt, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Native: DuckDB 2.0.0 scalar/generic/invoke.cpp, scalar/list/list_extract.cpp,
// MAP map_extract_value. DuckDB owns vector execution, equality and memory.
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_element_at.hpp"
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <algorithm>
#include <duckdb/common/type_visitor.hpp>
#include <limits>

namespace lemo {
namespace d = duckdb;
namespace {
using Native = d::unique_ptr<d::Expression>;
Native constant(d::Value value) { return d::make_uniq<d::BoundConstantExpression>(std::move(value)); }
Native reference(const d::LogicalType &type, d::idx_t index) { return d::make_uniq<d::BoundReferenceExpression>(type, index); }
Native null_test(Native expression) {
    auto result = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
    result->GetChildrenMutable().push_back(std::move(expression));
    return result;
}
void input_references(d::Expression &expression, const std::function<void(d::BoundReferenceExpression &)> &action) {
    if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_LAMBDA) return;
    if (expression.GetExpressionClass() == d::ExpressionClass::BOUND_REF) {
        action(expression.Cast<d::BoundReferenceExpression>()); return;
    }
    d::ExpressionIterator::EnumerateChildren(expression, [&](Native &child) { input_references(*child, action); });
}
Native invoke(d::Connection &connection, Native body, d::vector<Native> arguments) {
    auto lambda = d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA, d::LogicalType::LAMBDA,
        std::move(body), arguments.size());
    arguments.insert(arguments.begin(), std::move(lambda));
    return bind_native_scalar(connection, "main", "invoke", std::move(arguments));
}
Native call(d::Connection &connection, const std::string &name, Native first) {
    d::vector<Native> arguments; arguments.push_back(std::move(first));
    return bind_native_scalar(connection, "main", name, std::move(arguments));
}
// Spark natural nested ordering puts NULL before non-NULL at every depth.
// Native nested comparisons put NULL last. Non-NULL (valid, payload) tuples
// restore that order without changing the value returned by the fold.
Native array_extremum_order_key(d::Connection &connection, Native value) {
    const auto type = value->GetReturnType();
    if (type.id() == d::LogicalTypeId::SQLNULL) return constant(d::Value::BOOLEAN(false));
    Native payload;
    if (type.id() == d::LogicalTypeId::LIST || type.id() == d::LogicalTypeId::ARRAY) {
        const auto element = type.id() == d::LogicalTypeId::LIST ?
            d::ListType::GetChildType(type) : d::ArrayType::GetChildType(type);
        payload = bind_native_list_transform(connection, value->Copy(),
            array_extremum_order_key(connection, reference(element, 0)), 1);
    } else if (d::StructType::IsStruct(type)) {
        d::vector<Native> fields;
        for (d::idx_t i = 0; i < d::StructType::GetChildCount(type); ++i) {
            d::vector<Native> args; args.push_back(value->Copy());
            args.push_back(constant(d::Value::INTEGER(i + 1)));
            fields.push_back(array_extremum_order_key(connection,
                bind_native_scalar(connection, "main", "struct_extract_at", std::move(args))));
        }
        payload = bind_native_scalar(connection, "main", "row", std::move(fields));
    } else payload = value->Copy();
    const auto payload_type = payload->GetReturnType();
    payload = d::make_uniq<d::BoundCaseExpression>(null_test(value->Copy()),
        constant(d::Value(payload_type)), std::move(payload));
    Native valid = d::make_uniq<d::BoundCaseExpression>(null_test(std::move(value)),
        constant(d::Value::BOOLEAN(false)), constant(d::Value::BOOLEAN(true)));
    d::vector<Native> fields; fields.push_back(std::move(valid)); fields.push_back(std::move(payload));
    return bind_native_struct(connection, {"valid", "payload"}, std::move(fields));
}
Native execution_error(d::Connection &connection, const d::LogicalType &result_type, const std::string &message) {
    return bind_native_cast(connection, call(connection, "error", constant(d::Value(message))), result_type);
}
}
Native bind_native_element_at(d::Connection &connection, const catalyst::ElementAt &expression,
        Native collection, Native ordinal, const std::vector<d::LogicalType> &input_types) {
    if (!collection || !ordinal) throw std::invalid_argument("ElementAt native children are missing");
    const auto checked = expression.check_input_data_types();
    if (!checked.is_success()) throw std::invalid_argument("ElementAt requires prepared input types: " + checked.message);
    const auto collection_type = collection->GetReturnType(), ordinal_type = ordinal->GetReturnType();
    const auto output_type = expression.data_type();
    if (!collection_type.EqualsIncludingCollation(expression.left()->data_type()) ||
            !ordinal_type.EqualsIncludingCollation(expression.right()->data_type()))
        throw std::invalid_argument("ElementAt native child type changed from its AST");
    const bool map = collection_type.id() == d::LogicalTypeId::MAP;
    if (!map && expression.default_value() && !expression.default_value()->value().IsNull() &&
            !expression.default_value()->data_type().EqualsIncludingCollation(output_type))
        throw std::invalid_argument("ElementAt default literal must have the prepared element type");

    // Only already-evaluated input slots cross this outer boundary eagerly.
    // In particular a failing/volatile right computation stays under the
    // non-NULL-collection CASE, matching BinaryExpression.nullSafeEval.
    std::vector<d::idx_t> captures;
    input_references(*ordinal, [&](d::BoundReferenceExpression &ref) {
        const auto index = ref.Index();
        if (index >= input_types.size() || !ref.GetReturnType().EqualsIncludingCollation(input_types[index]))
            throw std::invalid_argument("ElementAt right reference differs from its lexical input layout");
        if (std::find(captures.begin(), captures.end(), index) == captures.end()) captures.push_back(index);
    });
    input_references(*ordinal, [&](d::BoundReferenceExpression &ref) {
        const auto found = std::find(captures.begin(), captures.end(), ref.Index());
        ref.IndexMutable() = captures.size() - 1 - (found - captures.begin());
    });
    // invoke reverses its argument slots: collection is 1, key/index is 0.
    const auto key_type = map ? ordinal_type : d::LogicalType::BIGINT;
    const auto value = [&] { return reference(collection_type, 1); };
    const auto key = [&] { return reference(key_type, 0); };
    d::vector<Native> extracting; extracting.push_back(value()); extracting.push_back(key());
    Native body = bind_native_scalar(connection, "main", map ? "map_extract_value" : "list_extract", std::move(extracting));
    if (!body->GetReturnType().EqualsIncludingCollation(output_type))
        throw std::invalid_argument("ElementAt native extraction changed the result type");
    if (!map) {
        const auto length = [&] { return call(connection, "array_length", value()); };
        auto zero = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,
            key(), constant(d::Value::BIGINT(0)));
        body = d::make_uniq<d::BoundCaseExpression>(std::move(zero),
            execution_error(connection, output_type, "INVALID_INDEX_OF_ZERO: SQL array indices start at 1"), std::move(body));
        auto above = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN, key(), length());
        d::vector<Native> negate; negate.push_back(constant(d::Value::BIGINT(0))); negate.push_back(length());
        auto below = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN, key(),
            bind_native_scalar(connection, "main", "-", std::move(negate), true));
        auto outside = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR,
            std::move(above), std::move(below));
        // A source NULL default has no observable payload type. Materialize
        // it in the actual element domain, including an untyped NULL literal.
        Native fallback = expression.default_value() && !expression.default_value()->value().IsNull() ?
            constant(expression.default_value()->value()) : constant(d::Value(output_type));
        if (expression.fail_on_error()) {
            d::vector<Native> message;
            message.push_back(constant(d::Value("INVALID_ARRAY_INDEX_IN_ELEMENT_AT: index ")));
            message.push_back(bind_native_cast(connection, key(), d::LogicalType::VARCHAR));
            message.push_back(constant(d::Value(" exceeds array length ")));
            message.push_back(bind_native_cast(connection, length(), d::LogicalType::VARCHAR));
            fallback = bind_native_cast(connection,
                call(connection, "error", bind_native_scalar(connection, "main", "concat", std::move(message))), output_type);
        }
        body = d::make_uniq<d::BoundCaseExpression>(std::move(outside), std::move(fallback), std::move(body));
        // The source Int.MinValue overflows Math.abs, then fails its negative
        // array access even with ANSI disabled; it does not select the default.
        auto minimum = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,
            key(), constant(d::Value::BIGINT(std::numeric_limits<int32_t>::min())));
        body = d::make_uniq<d::BoundCaseExpression>(std::move(minimum),
            execution_error(connection, output_type, "INVALID_ARRAY_INDEX_IN_ELEMENT_AT: minimum integer index"), std::move(body));
    }
    body = d::make_uniq<d::BoundCaseExpression>(null_test(key()), constant(d::Value(output_type)), std::move(body));
    d::vector<Native> inner;
    inner.push_back(reference(collection_type, captures.size()));
    inner.push_back(map ? std::move(ordinal) : bind_native_cast(connection, std::move(ordinal), d::LogicalType::BIGINT));
    auto selected = invoke(connection, std::move(body), std::move(inner));
    auto outer = d::make_uniq<d::BoundCaseExpression>(null_test(reference(collection_type, captures.size())),
        constant(d::Value(output_type)), std::move(selected));
    d::vector<Native> arguments; arguments.push_back(std::move(collection));
    for (const auto index : captures) arguments.push_back(reference(input_types[index], index));
    return invoke(connection, std::move(outer), std::move(arguments));
}
namespace {
Native reverse_list(d::Connection &connection, Native value) {
    d::vector<Native> args;
    args.push_back(std::move(value));
    args.push_back(constant(d::Value::BIGINT(-1)));
    args.push_back(constant(d::Value::BIGINT(1)));
    args.push_back(constant(d::Value::BIGINT(-1)));
    return bind_native_scalar(connection, "main", "array_slice", std::move(args));
}
}
Native bind_native_array_extremum(d::Connection &connection, Native input, bool maximum) {
    if (!input) throw std::invalid_argument("native array extremum requires its operand");
    const auto type = input->GetReturnType();
    if (type.id() != d::LogicalTypeId::LIST && type.id() != d::LogicalTypeId::ARRAY)
        throw std::invalid_argument("native array extremum requires a prepared array");
    const auto element = type.id() == d::LogicalTypeId::LIST ?
        d::ListType::GetChildType(type) : d::ArrayType::GetChildType(type);
    Native body = constant(d::Value(element));
    if (element.id() != d::LogicalTypeId::SQLNULL) {
        // Fold slots are [element, accumulator]. Strict comparison preserves
        // the first equal value, including its original collation spelling.
        Native candidate = reference(element, 0), previous = reference(element, 1);
        if (element.id() == d::LogicalTypeId::LIST || element.id() == d::LogicalTypeId::ARRAY ||
                d::StructType::IsStruct(element)) {
            candidate = array_extremum_order_key(connection, std::move(candidate));
            previous = array_extremum_order_key(connection, std::move(previous));
        }
        auto better = bind_native_comparison(connection, std::move(candidate), std::move(previous),
            maximum ? d::ExpressionType::COMPARE_GREATERTHAN : d::ExpressionType::COMPARE_LESSTHAN);
        Native merge = d::make_uniq<d::BoundCaseExpression>(std::move(better),
            reference(element, 0), reference(element, 1));
        merge = d::make_uniq<d::BoundCaseExpression>(null_test(reference(element, 1)),
            reference(element, 0), std::move(merge));
        merge = d::make_uniq<d::BoundCaseExpression>(null_test(reference(element, 0)),
            reference(element, 1), std::move(merge));
        body = bind_native_list_fold(connection, reference(type, 0), constant(d::Value(element)), std::move(merge));
        body = bind_native_cast(connection, std::move(body), element);
    }
    body = d::make_uniq<d::BoundCaseExpression>(null_test(reference(type, 0)),
        constant(d::Value(element)), std::move(body));
    d::vector<Native> args; args.push_back(std::move(input));
    return invoke(connection, std::move(body), std::move(args));
}
Native bind_native_reverse(d::Connection &connection, Native input) {
    if (!input) throw std::invalid_argument("native Reverse requires its operand");
    const auto type = input->GetReturnType();
    Native body;
    if (type.id() == d::LogicalTypeId::VARCHAR) {
        // Native reverse uses grapheme clusters. Source UTF8String.reverse
        // reverses code points: split on the empty separator, reverse the
        // native list, then concatenate without a separator.
        d::vector<Native> split;
        split.push_back(reference(type, 0)); split.push_back(constant(d::Value("")));
        auto characters = bind_native_scalar(connection, "main", "string_split", std::move(split));
        d::vector<Native> joined;
        joined.push_back(reverse_list(connection, std::move(characters)));
        joined.push_back(constant(d::Value("string_agg"))); joined.push_back(constant(d::Value("")));
        body = bind_native_scalar(connection, "main", "list_aggr", std::move(joined));
    } else if (type.id() == d::LogicalTypeId::LIST || type.id() == d::LogicalTypeId::ARRAY) {
        body = reverse_list(connection, reference(type, 0));
    } else throw std::invalid_argument("native Reverse requires a prepared string or array");
    body = bind_native_cast(connection, std::move(body), type);
    body = d::make_uniq<d::BoundCaseExpression>(null_test(reference(type, 0)), constant(d::Value(type)), std::move(body));
    d::vector<Native> args; args.push_back(std::move(input));
    return invoke(connection, std::move(body), std::move(args));
}
Native bind_native_flatten(d::Connection &connection, Native input) {
    if (!input) throw std::invalid_argument("native Flatten requires its operand");
    const auto type = input->GetReturnType();
    if (type.id() != d::LogicalTypeId::LIST && type.id() != d::LogicalTypeId::ARRAY)
        throw std::invalid_argument("native Flatten requires an array of arrays");
    const auto inner = type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(type) : d::ArrayType::GetChildType(type);
    if (inner.id() != d::LogicalTypeId::LIST && inner.id() != d::LogicalTypeId::ARRAY)
        throw std::invalid_argument("native Flatten requires array-valued elements");
    const auto output = d::LogicalType::LIST(inner.id() == d::LogicalTypeId::LIST ?
        d::ListType::GetChildType(inner) : d::ArrayType::GetChildType(inner));
    auto flattened = bind_native_cast(connection, call(connection, "flatten", reference(type, 0)), output);
    auto lengths = bind_native_list_transform(connection, reference(type, 0),
        call(connection, "array_length", reference(inner, 0)), 1);
    d::vector<Native> add;
    add.push_back(reference(d::LogicalType::BIGINT, 1)); add.push_back(reference(d::LogicalType::BIGINT, 0));
    auto total = bind_native_list_fold(connection, std::move(lengths), constant(d::Value::BIGINT(0)),
        bind_native_scalar(connection, "main", "+", std::move(add), true));
    // Fixed Spark ByteArrayUtils.MAX_ROUNDED_ARRAY_LENGTH is Int.MaxValue-15.
    // Check before native flatten allocates/materializes the joined elements.
    auto too_large = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,
        std::move(total), constant(d::Value::BIGINT(std::numeric_limits<int32_t>::max() - 15)));
    Native body = d::make_uniq<d::BoundCaseExpression>(std::move(too_large),
        execution_error(connection, output, "flatten exceeds the source array element-count domain"), std::move(flattened));
    // Inspect only child-container validity. Searching for a NULL nested
    // value through list_position would first materialize native sort keys
    // for the leaf values, before the source NULL/size checks can finish.
    auto has_null = bind_native_list_exists(connection, reference(type, 0), null_test(reference(inner, 0)), false);
    body = d::make_uniq<d::BoundCaseExpression>(std::move(has_null), constant(d::Value(output)), std::move(body));
    body = d::make_uniq<d::BoundCaseExpression>(null_test(reference(type, 0)), constant(d::Value(output)), std::move(body));
    d::vector<Native> args; args.push_back(std::move(input));
    return invoke(connection, std::move(body), std::move(args));
}
Native bind_native_slice(d::Connection &connection, Native array, Native start, Native length,
        const std::vector<d::LogicalType> &input_types) {
    if (!array || !start || !length) throw std::invalid_argument("native Slice requires all three operands");
    const auto array_type = array->GetReturnType();
    if ((array_type.id() != d::LogicalTypeId::LIST && array_type.id() != d::LogicalTypeId::ARRAY) ||
        !start->GetReturnType().EqualsIncludingCollation(d::LogicalType::INTEGER) ||
        !length->GetReturnType().EqualsIncludingCollation(d::LogicalType::INTEGER))
        throw std::invalid_argument("native Slice requires an array and prepared INTEGER controls");
    const auto output = array_type.id() == d::LogicalTypeId::LIST ? array_type :
        d::LogicalType::LIST(d::ArrayType::GetChildType(array_type));
    std::vector<d::idx_t> captures;
    const auto collect = [&](Native &argument) {
        input_references(*argument, [&](d::BoundReferenceExpression &ref) {
            const auto index = ref.Index();
            if (index >= input_types.size() || !ref.GetReturnType().EqualsIncludingCollation(input_types[index]))
                throw std::invalid_argument("Slice control reference differs from its lexical input layout");
            if (std::find(captures.begin(), captures.end(), index) == captures.end()) captures.push_back(index);
        });
    };
    collect(start); collect(length);
    const auto remap = [&](Native &argument, d::idx_t offset) {
        input_references(*argument, [&](d::BoundReferenceExpression &ref) {
            ref.IndexMutable() = offset + captures.size() - 1 -
                (std::find(captures.begin(), captures.end(), ref.Index()) - captures.begin());
        });
    };
    remap(start, 0); remap(length, 1);
    // Final frame: [length, start, array]. Only value slots are reused below.
    const auto start_value = [&] { return bind_native_cast(connection, reference(d::LogicalType::INTEGER, 1), d::LogicalType::BIGINT); };
    const auto length_value = [&] { return bind_native_cast(connection, reference(d::LogicalType::INTEGER, 0), d::LogicalType::BIGINT); };
    const auto size = [&] { return call(connection, "array_length", reference(array_type, 2)); };
    const auto arithmetic = [&](const char *name, Native left, Native right) {
        d::vector<Native> args; args.push_back(std::move(left)); args.push_back(std::move(right));
        return bind_native_scalar(connection, "main", name, std::move(args), true);
    };
    auto index = d::make_uniq<d::BoundCaseExpression>(
        d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN, start_value(), constant(d::Value::BIGINT(0))),
        arithmetic("+", start_value(), size()), arithmetic("-", start_value(), constant(d::Value::BIGINT(1))));
    auto remaining = arithmetic("-", size(), index->Copy());
    // Adopt fixed Spark codegen's clipped result length. Widening arithmetic
    // avoids the interpreted startIndex+length Int overflow at large controls.
    auto count = d::make_uniq<d::BoundCaseExpression>(
        d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN, length_value(), remaining->Copy()),
        std::move(remaining), length_value());
    d::vector<Native> slice;
    slice.push_back(reference(array_type, 2));
    slice.push_back(arithmetic("+", index->Copy(), constant(d::Value::BIGINT(1))));
    slice.push_back(arithmetic("+", index->Copy(), std::move(count)));
    Native body = bind_native_cast(connection, bind_native_scalar(connection, "main", "array_slice", std::move(slice)), output);
    d::vector<Native> empty;
    empty.push_back(reference(array_type, 2)); empty.push_back(constant(d::Value::BIGINT(0))); empty.push_back(constant(d::Value::BIGINT(0)));
    auto outside = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR,
        d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN, index->Copy(), constant(d::Value::BIGINT(0))),
        d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHANOREQUALTO, index->Copy(), size()));
    body = d::make_uniq<d::BoundCaseExpression>(std::move(outside),
        bind_native_cast(connection, bind_native_scalar(connection, "main", "array_slice", std::move(empty)), output), std::move(body));
    body = d::make_uniq<d::BoundCaseExpression>(
        d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN, length_value(), constant(d::Value::BIGINT(0))),
        execution_error(connection, output, "INVALID_PARAMETER_VALUE.LENGTH: slice length must be nonnegative"), std::move(body));
    body = d::make_uniq<d::BoundCaseExpression>(
        d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL, start_value(), constant(d::Value::BIGINT(0))),
        execution_error(connection, output, "INVALID_PARAMETER_VALUE.START: slice start must not be zero"), std::move(body));
    body = d::make_uniq<d::BoundCaseExpression>(null_test(reference(d::LogicalType::INTEGER, 0)), constant(d::Value(output)), std::move(body));
    d::vector<Native> length_args;
    length_args.push_back(reference(array_type, captures.size() + 1));
    length_args.push_back(reference(d::LogicalType::INTEGER, 0)); length_args.push_back(std::move(length));
    auto selected = invoke(connection, std::move(body), std::move(length_args));
    auto start_body = d::make_uniq<d::BoundCaseExpression>(null_test(reference(d::LogicalType::INTEGER, 0)),
        constant(d::Value(output)), std::move(selected));
    d::vector<Native> start_args;
    start_args.push_back(reference(array_type, captures.size()));
    for (d::idx_t i = 0; i < captures.size(); ++i) start_args.push_back(reference(input_types[captures[i]], captures.size() - 1 - i));
    start_args.push_back(std::move(start));
    auto with_start = invoke(connection, std::move(start_body), std::move(start_args));
    auto outer = d::make_uniq<d::BoundCaseExpression>(null_test(reference(array_type, captures.size())),
        constant(d::Value(output)), std::move(with_start));
    d::vector<Native> args; args.push_back(std::move(array));
    for (auto index : captures) args.push_back(reference(input_types[index], index));
    return invoke(connection, std::move(outer), std::move(args));
}
Native bind_native_array_repeat(d::Connection &connection, Native element, Native count,
        const std::vector<d::LogicalType> &input_types) {
    if (!element || !count || !count->GetReturnType().EqualsIncludingCollation(d::LogicalType::INTEGER))
        throw std::invalid_argument("native ArrayRepeat requires an element and prepared INTEGER count");
    const auto element_type = element->GetReturnType();
    const auto output = d::LogicalType::LIST(element_type);
    std::vector<d::idx_t> captures;
    input_references(*element, [&](d::BoundReferenceExpression &ref) {
        const auto index = ref.Index();
        if (index >= input_types.size() || !ref.GetReturnType().EqualsIncludingCollation(input_types[index]))
            throw std::invalid_argument("ArrayRepeat element reference differs from lexical input layout");
        if (std::find(captures.begin(), captures.end(), index) == captures.end()) captures.push_back(index);
    });
    input_references(*element, [&](d::BoundReferenceExpression &ref) {
        ref.IndexMutable() = captures.size() - 1 -
            (std::find(captures.begin(), captures.end(), ref.Index()) - captures.begin());
    });
    // Inner frame [element,count]. Even a zero/negative count evaluates the
    // element once, as source eval does; NULL elements are valid fill values.
    auto nonnegative = d::make_uniq<d::BoundCaseExpression>(
        d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_LESSTHAN,
            reference(d::LogicalType::INTEGER, 1), constant(d::Value::INTEGER(0))),
        constant(d::Value::INTEGER(0)), reference(d::LogicalType::INTEGER, 1));
    d::vector<Native> resize;
    resize.push_back(constant(d::Value::LIST(element_type, {})));
    resize.push_back(std::move(nonnegative)); resize.push_back(reference(element_type, 0));
    auto filled = bind_native_cast(connection, bind_native_scalar(connection, "main", "list_resize", std::move(resize)), output);
    d::vector<Native> fill_args;
    fill_args.push_back(reference(d::LogicalType::INTEGER, captures.size())); fill_args.push_back(std::move(element));
    Native body = invoke(connection, std::move(filled), std::move(fill_args));
    // Fixed Spark eval checks count and its Int.MaxValue-15 allocation limit
    // before evaluating the element. JVM codegen's eager-element path differs;
    // the native lowering deliberately retains the eval contract.
    auto too_large = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,
        reference(d::LogicalType::INTEGER, captures.size()), constant(d::Value::INTEGER(std::numeric_limits<int32_t>::max() - 15)));
    body = d::make_uniq<d::BoundCaseExpression>(std::move(too_large),
        execution_error(connection, output, "array_repeat exceeds the source array element-count domain"), std::move(body));
    body = d::make_uniq<d::BoundCaseExpression>(null_test(reference(d::LogicalType::INTEGER, captures.size())),
        constant(d::Value(output)), std::move(body));
    d::vector<Native> args; args.push_back(std::move(count));
    for (auto index : captures) args.push_back(reference(input_types[index], index));
    return invoke(connection, std::move(body), std::move(args));
}
Native bind_native_array_join(d::Connection &connection, Native array, Native delimiter, Native replacement,
        const std::vector<d::LogicalType> &input_types) {
    if (!array || !delimiter) throw std::invalid_argument("native ArrayJoin requires array and delimiter");
    const auto array_type = array->GetReturnType(), delimiter_type = delimiter->GetReturnType();
    if (array_type.id() != d::LogicalTypeId::LIST && array_type.id() != d::LogicalTypeId::ARRAY)
        throw std::invalid_argument("native ArrayJoin requires an array");
    const auto output = array_type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(array_type) : d::ArrayType::GetChildType(array_type);
    const bool with_replacement = bool(replacement);
    const auto replacement_type = with_replacement ? replacement->GetReturnType() : d::LogicalType::VARCHAR;
    if (output.id() != d::LogicalTypeId::VARCHAR || delimiter_type.id() != d::LogicalTypeId::VARCHAR || replacement_type.id() != d::LogicalTypeId::VARCHAR)
        throw std::invalid_argument("native ArrayJoin requires prepared string elements and controls");
    std::vector<d::idx_t> captures;
    const auto collect = [&](Native &argument) {
        if (!argument) return;
        input_references(*argument, [&](d::BoundReferenceExpression &ref) {
            const auto index = ref.Index();
            if (index >= input_types.size() || !ref.GetReturnType().EqualsIncludingCollation(input_types[index]))
                throw std::invalid_argument("ArrayJoin control reference differs from lexical input layout");
            if (std::find(captures.begin(), captures.end(), index) == captures.end()) captures.push_back(index);
        });
    };
    collect(delimiter); collect(replacement);
    const auto remap = [&](Native &argument, d::idx_t offset) {
        if (!argument) return;
        input_references(*argument, [&](d::BoundReferenceExpression &ref) {
            ref.IndexMutable() = offset + captures.size() - 1 -
                (std::find(captures.begin(), captures.end(), ref.Index()) - captures.begin());
        });
    };
    remap(delimiter, 0); remap(replacement, 1);
    // Final frame is [replacement,delimiter,array] or [delimiter,array].
    const d::idx_t array_index = with_replacement ? 2 : 1, delimiter_index = with_replacement ? 1 : 0;
    // These are byte-preserving casts: concatenation does not compare keys.
    // Restore the array element's collation/type on the final scalar result.
    auto values = bind_native_cast(connection, reference(array_type, array_index), d::LogicalType::LIST(d::LogicalType::VARCHAR));
    if (with_replacement) {
        auto coalesce = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, d::LogicalType::VARCHAR);
        coalesce->GetChildrenMutable().push_back(reference(d::LogicalType::VARCHAR, 0));
        coalesce->GetChildrenMutable().push_back(reference(d::LogicalType::VARCHAR, 1));
        d::vector<Native> lambda_captures;
        lambda_captures.push_back(bind_native_cast(connection, reference(replacement_type, 0), d::LogicalType::VARCHAR));
        values = bind_native_list_transform(connection, std::move(values), std::move(coalesce), 1, std::move(lambda_captures));
    } else {
        auto present = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NOT_NULL, d::LogicalType::BOOLEAN);
        present->GetChildrenMutable().push_back(reference(d::LogicalType::VARCHAR, 0));
        values = bind_native_list_filter(connection, std::move(values), std::move(present), 1);
    }
    // list_aggr extra arguments must be constants. Put a dynamic delimiter in
    // all but the first native piece, then aggregate with a constant empty sep.
    d::vector<Native> concat;
    concat.push_back(reference(d::LogicalType::VARCHAR, 2)); concat.push_back(reference(d::LogicalType::VARCHAR, 1));
    auto piece = d::make_uniq<d::BoundCaseExpression>(
        d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,
            bind_native_zero_based_lambda_index(connection, 0), constant(d::Value::INTEGER(0))),
        reference(d::LogicalType::VARCHAR, 1), bind_native_scalar(connection, "main", "concat", std::move(concat)));
    d::vector<Native> separator_capture;
    separator_capture.push_back(bind_native_cast(connection, reference(delimiter_type, delimiter_index), d::LogicalType::VARCHAR));
    auto pieces = bind_native_list_transform(connection, std::move(values), std::move(piece), 2, std::move(separator_capture));
    d::vector<Native> join;
    join.push_back(std::move(pieces)); join.push_back(constant(d::Value("string_agg"))); join.push_back(constant(d::Value("")));
    auto joined = bind_native_scalar(connection, "main", "list_aggr", std::move(join));
    auto nonempty = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, d::LogicalType::VARCHAR);
    nonempty->GetChildrenMutable().push_back(std::move(joined)); nonempty->GetChildrenMutable().push_back(constant(d::Value("")));
    Native body = bind_native_cast(connection, std::move(nonempty), output);
    Native selected;
    if (with_replacement) {
        body = d::make_uniq<d::BoundCaseExpression>(null_test(reference(replacement_type, 0)), constant(d::Value(output)), std::move(body));
        d::vector<Native> replacement_args;
        replacement_args.push_back(reference(array_type, captures.size() + 1));
        replacement_args.push_back(reference(delimiter_type, 0)); replacement_args.push_back(std::move(replacement));
        selected = invoke(connection, std::move(body), std::move(replacement_args));
    } else selected = std::move(body);
    auto delimiter_body = d::make_uniq<d::BoundCaseExpression>(null_test(reference(delimiter_type, 0)), constant(d::Value(output)), std::move(selected));
    d::vector<Native> delimiter_args;
    delimiter_args.push_back(reference(array_type, captures.size()));
    if (with_replacement)
        for (d::idx_t i = 0; i < captures.size(); ++i) delimiter_args.push_back(reference(input_types[captures[i]], captures.size() - 1 - i));
    delimiter_args.push_back(std::move(delimiter));
    auto with_delimiter = invoke(connection, std::move(delimiter_body), std::move(delimiter_args));
    auto outer = d::make_uniq<d::BoundCaseExpression>(null_test(reference(array_type, captures.size())), constant(d::Value(output)), std::move(with_delimiter));
    d::vector<Native> args; args.push_back(std::move(array));
    for (auto index : captures) args.push_back(reference(input_types[index], index));
    return invoke(connection, std::move(outer), std::move(args));
}
Native bind_native_array_compact(d::Connection &connection, Native array) {
    if (!array) throw std::invalid_argument("ArrayCompact requires its array");
    const auto original = array->GetReturnType();
    if (original.id() != d::LogicalTypeId::LIST && original.id() != d::LogicalTypeId::ARRAY)
        throw std::invalid_argument("ArrayCompact requires a prepared array");
    const auto output = original.id() == d::LogicalTypeId::LIST ? original :
        d::LogicalType::LIST(d::ArrayType::GetChildType(original));
    const auto element = d::ListType::GetChildType(output);
    auto predicate = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NOT_NULL, d::LogicalType::BOOLEAN);
    predicate->GetChildrenMutable().push_back(reference(element, 0));
    array = bind_native_cast(connection, std::move(array), output);
    return bind_native_list_filter(connection, std::move(array), std::move(predicate), 1);
}
Native bind_native_sort_array(d::Connection &connection, Native array, Native ascending,
        const std::vector<d::LogicalType> &input_types) {
    if (!array || !ascending) throw std::invalid_argument("SortArray requires both operands");
    const auto type = array->GetReturnType();
    if ((type.id() != d::LogicalTypeId::LIST && type.id() != d::LogicalTypeId::ARRAY) ||
            !ascending->GetReturnType().EqualsIncludingCollation(d::LogicalType::BOOLEAN))
        throw std::invalid_argument("SortArray requires a prepared array and BOOLEAN direction");
    const auto element = type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(type) : d::ArrayType::GetChildType(type);
    std::vector<d::idx_t> captures;
    input_references(*ascending, [&](d::BoundReferenceExpression &ref) {
        const auto index = ref.Index();
        if (index >= input_types.size() || !ref.GetReturnType().EqualsIncludingCollation(input_types[index]))
            throw std::invalid_argument("SortArray direction differs from lexical input layout");
        if (std::find(captures.begin(), captures.end(), index) == captures.end()) captures.push_back(index);
    });
    input_references(*ascending, [&](d::BoundReferenceExpression &ref) {
        ref.IndexMutable() = captures.size() - 1 -
            (std::find(captures.begin(), captures.end(), ref.Index()) - captures.begin());
    });
    // Native comparator slots are [right,left,direction capture]. The same
    // recursive NULL-first key used by ArrayMin/Max preserves nested ordering.
    auto left = array_extremum_order_key(connection, reference(element, 1));
    auto right = array_extremum_order_key(connection, reference(element, 0));
    auto less = bind_native_comparison(connection, left->Copy(), right->Copy(), d::ExpressionType::COMPARE_LESSTHAN);
    auto greater = bind_native_comparison(connection, std::move(left), std::move(right), d::ExpressionType::COMPARE_GREATERTHAN);
    Native positive = d::make_uniq<d::BoundCaseExpression>(reference(d::LogicalType::BOOLEAN, 2),
        constant(d::Value::INTEGER(1)), constant(d::Value::INTEGER(-1)));
    Native negative = d::make_uniq<d::BoundCaseExpression>(reference(d::LogicalType::BOOLEAN, 2),
        constant(d::Value::INTEGER(-1)), constant(d::Value::INTEGER(1)));
    Native comparator = d::make_uniq<d::BoundCaseExpression>(std::move(greater), std::move(positive), constant(d::Value::INTEGER(0)));
    comparator = d::make_uniq<d::BoundCaseExpression>(std::move(less), std::move(negative), std::move(comparator));
    d::vector<Native> sort_captures; sort_captures.push_back(reference(d::LogicalType::BOOLEAN, 0));
    auto sorted = bind_native_list_sort(connection, reference(type, 1), std::move(comparator), false, std::move(sort_captures));
    Native body = d::make_uniq<d::BoundCaseExpression>(null_test(reference(d::LogicalType::BOOLEAN, 0)),
        constant(d::Value(type)), std::move(sorted));
    d::vector<Native> inner;
    inner.push_back(reference(type, captures.size())); inner.push_back(std::move(ascending));
    auto selected = invoke(connection, std::move(body), std::move(inner));
    Native guarded = d::make_uniq<d::BoundCaseExpression>(null_test(reference(type, captures.size())),
        constant(d::Value(type)), std::move(selected));
    d::vector<Native> outer; outer.push_back(std::move(array));
    for (auto capture : captures) outer.push_back(reference(input_types[capture], capture));
    return invoke(connection, std::move(guarded), std::move(outer));
}
Native bind_native_array_insert(d::Connection &connection, Native array, Native position, Native item,
        bool legacy, const std::vector<d::LogicalType> &input_types) {
    if (!array || !position || !item) throw std::invalid_argument("array insertion requires all three operands");
    const auto original = array->GetReturnType();
    if ((original.id() != d::LogicalTypeId::LIST && original.id() != d::LogicalTypeId::ARRAY) ||
            !position->GetReturnType().EqualsIncludingCollation(d::LogicalType::INTEGER))
        throw std::invalid_argument("array insertion requires prepared array/INTEGER operands");
    const auto output = original.id() == d::LogicalTypeId::LIST ? original :
        d::LogicalType::LIST(d::ArrayType::GetChildType(original));
    const auto element = d::ListType::GetChildType(output);
    if (!item->GetReturnType().EqualsIncludingCollation(element))
        throw std::invalid_argument("array insertion item differs from its prepared element type");
    array = bind_native_cast(connection, std::move(array), output);
    std::vector<d::idx_t> captures;
    const auto collect = [&](Native &expression) {
        input_references(*expression, [&](d::BoundReferenceExpression &ref) {
            const auto index = ref.Index();
            if (index >= input_types.size() || !ref.GetReturnType().EqualsIncludingCollation(input_types[index]))
                throw std::invalid_argument("array insertion operand differs from lexical input layout");
            if (std::find(captures.begin(), captures.end(), index) == captures.end()) captures.push_back(index);
        });
    };
    collect(position); collect(item);
    const auto remap = [&](Native &expression, d::idx_t offset) {
        input_references(*expression, [&](d::BoundReferenceExpression &ref) {
            ref.IndexMutable() = offset + captures.size() - 1 -
                (std::find(captures.begin(), captures.end(), ref.Index()) - captures.begin());
        });
    };
    remap(position, 0); remap(item, 1);
    // Final frame [item, position, array]. Widen positions before negation:
    // Int.MinValue must fail the allocation bound, never wrap into an index.
    const auto pos = [&] { return bind_native_cast(connection, reference(d::LogicalType::INTEGER, 1), d::LogicalType::BIGINT); };
    const auto size = [&] { return call(connection, "array_length", reference(output, 2)); };
    const auto number = [&](int64_t value) { return constant(d::Value::BIGINT(value)); };
    const auto arithmetic = [&](const char *name, Native a, Native b) {
        d::vector<Native> args; args.push_back(std::move(a)); args.push_back(std::move(b));
        return bind_native_scalar(connection, "main", name, std::move(args), true);
    };
    const auto compare = [&](d::ExpressionType op, Native a, Native b) {
        return d::BoundComparisonExpression::Create(op, std::move(a), std::move(b));
    };
    const auto resize = [&](Native list, Native count) {
        d::vector<Native> args; args.push_back(std::move(list)); args.push_back(std::move(count));
        return bind_native_cast(connection, bind_native_scalar(connection, "main", "list_resize", std::move(args)), output);
    };
    const auto slice = [&](Native begin, Native end) {
        d::vector<Native> args; args.push_back(reference(output, 2));
        args.push_back(std::move(begin)); args.push_back(std::move(end));
        return bind_native_cast(connection, bind_native_scalar(connection, "main", "array_slice", std::move(args)), output);
    };
    auto negative = compare(d::ExpressionType::COMPARE_LESSTHAN, pos(), number(0));
    auto magnitude = arithmetic("-", number(0), pos());
    auto extends_left = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,
        negative->Copy(), compare(d::ExpressionType::COMPARE_GREATERTHAN, magnitude->Copy(), size()));
    Native index = d::make_uniq<d::BoundCaseExpression>(negative->Copy(),
        arithmetic("+", arithmetic("+", pos(), size()), number(legacy ? 0 : 1)), arithmetic("-", pos(), number(1)));
    index = d::make_uniq<d::BoundCaseExpression>(extends_left->Copy(), number(0), std::move(index));
    // Bind both candidate result lengths explicitly.
    d::vector<Native> lengths; lengths.push_back(arithmetic("+", size(), number(1)));
    lengths.push_back(arithmetic("+", index->Copy(), number(1)));
    auto regular_length = bind_native_scalar(connection, "main", "greatest", std::move(lengths));
    Native total = d::make_uniq<d::BoundCaseExpression>(extends_left->Copy(),
        arithmetic("+", magnitude->Copy(), number(legacy ? 1 : 0)), std::move(regular_length));
    auto clipped_prefix = slice(number(1), index->Copy());
    Native prefix = d::make_uniq<d::BoundCaseExpression>(compare(d::ExpressionType::COMPARE_GREATERTHAN, index->Copy(), size()),
        resize(clipped_prefix->Copy(), index->Copy()), std::move(clipped_prefix));
    Native suffix = d::make_uniq<d::BoundCaseExpression>(extends_left->Copy(), reference(output, 2),
        slice(arithmetic("+", index->Copy(), number(1)), size()));
    auto empty = constant(d::Value::LIST(element, d::vector<d::Value>{}));
    auto padding = arithmetic("-", arithmetic("-", total->Copy(), size()), number(1));
    Native gap = d::make_uniq<d::BoundCaseExpression>(extends_left->Copy(), resize(empty->Copy(), std::move(padding)), std::move(empty));
    auto singleton = bind_native_cast(connection, call(connection, "list_value", reference(element, 0)), output);
    // Native list_concat is variadic. Materialize the final result once rather
    // than concatenate the prefix/item pair into an extra intermediate list.
    d::vector<Native> parts;
    parts.push_back(std::move(prefix)); parts.push_back(std::move(singleton));
    parts.push_back(std::move(gap)); parts.push_back(std::move(suffix));
    Native body = bind_native_cast(connection, bind_native_scalar(connection, "main", "list_concat", std::move(parts)), output);
    body = d::make_uniq<d::BoundCaseExpression>(compare(d::ExpressionType::COMPARE_GREATERTHAN,
        std::move(total), number(std::numeric_limits<int32_t>::max() - 15)),
        execution_error(connection, output, "array_insert exceeds the source array element-count domain"), std::move(body));
    body = d::make_uniq<d::BoundCaseExpression>(compare(d::ExpressionType::COMPARE_EQUAL, pos(), number(0)),
        execution_error(connection, output, "INVALID_INDEX_OF_ZERO: array_insert indices start at 1"), std::move(body));
    // Even NULL items are evaluated once, before index and allocation errors.
    d::vector<Native> final_args;
    final_args.push_back(reference(output, captures.size() + 1));
    final_args.push_back(reference(d::LogicalType::INTEGER, 0)); final_args.push_back(std::move(item));
    auto inserted = invoke(connection, std::move(body), std::move(final_args));
    Native position_guard = d::make_uniq<d::BoundCaseExpression>(null_test(reference(d::LogicalType::INTEGER, 0)),
        constant(d::Value(output)), std::move(inserted));
    d::vector<Native> middle;
    for (d::idx_t i = 0; i <= captures.size(); ++i) middle.push_back(reference(
        i == 0 ? output : input_types[captures[i - 1]], i == 0 ? captures.size() : captures.size() - i));
    // middle arguments reverse to [position, captures(reversed), array].
    middle.push_back(std::move(position));
    auto selected = invoke(connection, std::move(position_guard), std::move(middle));
    Native array_guard = d::make_uniq<d::BoundCaseExpression>(null_test(reference(output, captures.size())),
        constant(d::Value(output)), std::move(selected));
    d::vector<Native> outer; outer.push_back(std::move(array));
    for (auto capture : captures) outer.push_back(reference(input_types[capture], capture));
    return invoke(connection, std::move(array_guard), std::move(outer));
}
Native bind_native_array_set(d::Connection &connection, NativeArraySetKind kind, Native array, Native other,
        const std::vector<d::LogicalType> &input_types) {
    if (!array) throw std::invalid_argument("array set operation requires its array");
    const auto original = array->GetReturnType();
    if (original.id() != d::LogicalTypeId::LIST && original.id() != d::LogicalTypeId::ARRAY)
        throw std::invalid_argument("array set operation requires a prepared array");
    const auto output = original.id() == d::LogicalTypeId::LIST ? original :
        d::LogicalType::LIST(d::ArrayType::GetChildType(original));
    array = bind_native_cast(connection, std::move(array), output);
    if (kind == NativeArraySetKind::Distinct) {
        if (other) throw std::invalid_argument("ArrayDistinct has only one operand");
        return call(connection, "list_distinct_stable", std::move(array));
    }
    if (!other) throw std::invalid_argument("binary array set operation requires both operands");
    other = bind_native_cast(connection, std::move(other), output);
    std::vector<d::idx_t> captures;
    input_references(*other, [&](d::BoundReferenceExpression &ref) {
        const auto index = ref.Index();
        if (index >= input_types.size() || !ref.GetReturnType().EqualsIncludingCollation(input_types[index]))
            throw std::invalid_argument("array set right reference differs from lexical input layout");
        if (std::find(captures.begin(), captures.end(), index) == captures.end()) captures.push_back(index);
    });
    input_references(*other, [&](d::BoundReferenceExpression &ref) {
        ref.IndexMutable() = captures.size() - 1 -
            (std::find(captures.begin(), captures.end(), ref.Index()) - captures.begin());
    });
    d::vector<Native> args; args.push_back(reference(output, 1)); args.push_back(reference(output, 0));
    const auto name = kind == NativeArraySetKind::Union ? "list_union_stable" :
        kind == NativeArraySetKind::Intersect ? "list_intersect_stable" : "list_except_stable";
    auto body = bind_native_scalar(connection, "main", name, std::move(args));
    d::vector<Native> inner;
    inner.push_back(reference(output, captures.size())); inner.push_back(std::move(other));
    auto selected = invoke(connection, std::move(body), std::move(inner));
    Native guarded = d::make_uniq<d::BoundCaseExpression>(null_test(reference(output, captures.size())),
        constant(d::Value(output)), std::move(selected));
    d::vector<Native> outer; outer.push_back(std::move(array));
    for (auto index : captures) outer.push_back(reference(input_types[index], index));
    return invoke(connection, std::move(guarded), std::move(outer));
}
Native bind_native_array_search(d::Connection &connection, NativeArraySearchKind kind, Native array, Native value,
        const std::vector<d::LogicalType> &input_types) {
    if (!array || !value) throw std::invalid_argument("native array search requires both operands");
    const auto array_type = array->GetReturnType(), value_type = value->GetReturnType();
    const bool position = kind == NativeArraySearchKind::Position;
    const bool removing = kind == NativeArraySearchKind::Remove;
    const auto output_type = position ? d::LogicalType::BIGINT : removing ?
        (array_type.id() == d::LogicalTypeId::LIST ? array_type : d::LogicalType::LIST(d::ArrayType::GetChildType(array_type))) :
        d::LogicalType::BOOLEAN;
    std::vector<d::idx_t> captures;
    input_references(*value, [&](d::BoundReferenceExpression &ref) {
        const auto index = ref.Index();
        if (index >= input_types.size() || !ref.GetReturnType().EqualsIncludingCollation(input_types[index]))
            throw std::invalid_argument("array search value reference differs from lexical input layout");
        if (std::find(captures.begin(), captures.end(), index) == captures.end()) captures.push_back(index);
    });
    input_references(*value, [&](d::BoundReferenceExpression &ref) {
        ref.IndexMutable() = captures.size() - 1 -
            (std::find(captures.begin(), captures.end(), ref.Index()) - captures.begin());
    });
    const auto search = [&](const std::string &name, Native needle) {
        d::vector<Native> args;
        args.push_back(reference(array_type, 1)); args.push_back(std::move(needle));
        return bind_native_scalar(connection, "main", name, std::move(args));
    };
    Native body;
    if (removing) {
        if (value_type.id() == d::LogicalTypeId::SQLNULL) {
            // A NullType needle still evaluates once under the left guard,
            // then returns NULL; no invalid NullType comparison is needed.
            body = constant(d::Value(output_type));
        } else {
            // IS DISTINCT FROM keeps NULL elements for a non-NULL needle,
            // while native recursive comparison owns nested/NaN/collation keys.
            auto keep = bind_native_comparison(connection, reference(value_type, 0), reference(value_type, 1),
                d::ExpressionType::COMPARE_DISTINCT_FROM);
            d::vector<Native> lambda_captures;
            lambda_captures.push_back(reference(value_type, 0));
            const auto list_type = d::LogicalType::LIST(value_type);
            auto filtered = bind_native_list_filter(connection,
                bind_native_cast(connection, reference(array_type, 1), list_type), std::move(keep), 1, std::move(lambda_captures));
            body = bind_native_cast(connection, std::move(filtered), output_type);
        }
    } else if (kind == NativeArraySearchKind::Overlap) {
        const auto element = array_type.id() == d::LogicalTypeId::LIST ?
            d::ListType::GetChildType(array_type) : d::ArrayType::GetChildType(array_type);
        Native hit, missed;
        if (element.id() == d::LogicalTypeId::SQLNULL) {
            // Two NullType element arrays have no non-NULL match. Their
            // lengths alone distinguish empty FALSE from nonempty NULL.
            hit = constant(d::Value::BOOLEAN(false));
            missed = constant(d::Value(output_type));
        } else {
            const bool collated = d::TypeVisitor::Contains(element, [](const d::LogicalType &type) {
                return type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty();
            });
            if (collated) {
                // list_has_any uses raw native sort keys. list_contains has
                // PUSH_COMBINABLE_COLLATIONS; retain its binding for these keys.
                d::vector<Native> args;
                args.push_back(reference(value_type, 1)); args.push_back(reference(element, 0));
                auto contains = bind_native_scalar(connection, "main", "list_contains", std::move(args));
                d::vector<Native> lambda_captures;
                lambda_captures.push_back(reference(value_type, 0));
                auto matches = bind_native_list_transform(connection, reference(array_type, 1),
                    std::move(contains), 1, std::move(lambda_captures));
                d::vector<Native> any;
                any.push_back(std::move(matches)); any.push_back(constant(d::Value::BOOLEAN(true)));
                hit = bind_native_scalar(connection, "main", "list_contains", std::move(any));
            } else {
                hit = search("list_has_any", reference(value_type, 0));
            }
            d::vector<Native> right_null_args;
            right_null_args.push_back(reference(value_type, 0));
            right_null_args.push_back(constant(d::Value(element)));
            auto both_no_nulls = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,
                null_test(search("list_position", constant(d::Value(element)))),
                null_test(bind_native_scalar(connection, "main", "list_position", std::move(right_null_args))));
            missed = d::make_uniq<d::BoundCaseExpression>(std::move(both_no_nulls),
                constant(d::Value::BOOLEAN(false)), constant(d::Value(output_type)));
        }
        body = d::make_uniq<d::BoundCaseExpression>(std::move(hit),
            constant(d::Value::BOOLEAN(true)), std::move(missed));
        auto empty = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR,
            d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,
                call(connection, "array_length", reference(array_type, 1)), constant(d::Value::BIGINT(0))),
            d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,
                call(connection, "array_length", reference(value_type, 0)), constant(d::Value::BIGINT(0))));
        body = d::make_uniq<d::BoundCaseExpression>(std::move(empty), constant(d::Value::BOOLEAN(false)), std::move(body));
    } else if (position) {
        auto found = bind_native_cast(connection, search("list_position", reference(value_type, 0)), output_type);
        auto coalesce = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, output_type);
        coalesce->GetChildrenMutable().push_back(std::move(found));
        coalesce->GetChildrenMutable().push_back(constant(d::Value::BIGINT(0)));
        body = std::move(coalesce);
        // Spark arrays have an Int element count; do not expose the native
        // position kernel's 32-bit cast to a larger native-only list domain.
        auto too_large = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,
            call(connection, "array_length", reference(array_type, 1)),
            constant(d::Value::BIGINT(std::numeric_limits<int32_t>::max())));
        body = d::make_uniq<d::BoundCaseExpression>(std::move(too_large),
            execution_error(connection, output_type, "array_position exceeds the source array element-count domain"), std::move(body));
    } else {
        auto no_null = null_test(search("list_position", constant(d::Value(value_type))));
        auto missed = d::make_uniq<d::BoundCaseExpression>(std::move(no_null),
            constant(d::Value::BOOLEAN(false)), constant(d::Value(output_type)));
        body = d::make_uniq<d::BoundCaseExpression>(search("list_contains", reference(value_type, 0)),
            constant(d::Value::BOOLEAN(true)), std::move(missed));
    }
    body = d::make_uniq<d::BoundCaseExpression>(null_test(reference(value_type, 0)),
        constant(d::Value(output_type)), std::move(body));
    d::vector<Native> inner;
    inner.push_back(reference(array_type, captures.size())); inner.push_back(std::move(value));
    auto selected = invoke(connection, std::move(body), std::move(inner));
    auto outer = d::make_uniq<d::BoundCaseExpression>(null_test(reference(array_type, captures.size())),
        constant(d::Value(output_type)), std::move(selected));
    d::vector<Native> arguments; arguments.push_back(std::move(array));
    for (auto index : captures) arguments.push_back(reference(input_types[index], index));
    return invoke(connection, std::move(outer), std::move(arguments));
}
} // namespace lemo
