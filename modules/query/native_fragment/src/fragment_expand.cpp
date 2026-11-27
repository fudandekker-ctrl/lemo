#include "fragment_internal.hpp"
#include <duckdb/main/connection.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include <duckdb/planner/operator/logical_unnest.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/table_function.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/aggregate_function.hpp>
#include <duckdb/function/window_function.hpp>
#include <map>
#include <mutex>
#include <set>
#include <stdexcept>
#include <functional>
namespace lemo::native_fragment_detail {
// list-of-structs Expand is admitted; this is not a general UNNEST capability.
const d::BoundFunctionExpression &expand_builtin(d::ClientContext &context,
        const d::Expression &expression, const char *name) {
    require(expression.GetExpressionClass() == d::ExpressionClass::BOUND_FUNCTION,
        "Expand requires a bound builtin function");
    const auto &call = expression.Cast<d::BoundFunctionExpression>();
    require(call.Function().GetName().GetIdentifierName() == name,
        "Expand builtin function name differs");
    auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(context, "system", "main", name);
    bool builtin = false;
    for (size_t i = 0; i < entry.functions.Size(); ++i)
        builtin |= call.Function().GetDefinition() == entry.functions.GetFunctionByOffset(i);
    require(builtin, "Expand requires the original builtin definition");
    return call;
}

void validate_expand_binding(d::ClientContext &context, const d::BoundFunctionExpression &call,
        bool named_fields) {
    auto binder = d::Binder::CreateBinder(context);
    d::FunctionBinder functions(*binder);
    auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(context, "system", "main",
        call.Function().GetName());
    d::ErrorData error;
    d::unique_ptr<d::Expression> expected;
    if (named_fields) {
        d::vector<d::pair<d::Identifier, d::unique_ptr<d::Expression>>> fields;
        for (size_t i = 0; i < call.GetChildren().size(); ++i)
            fields.emplace_back(d::StructType::GetChildName(call.GetReturnType(), i), call.GetChildren()[i]->Copy());
        expected = functions.BindScalarFunction(entry, std::move(fields), error);
    } else {
        d::vector<d::unique_ptr<d::Expression>> children;
        for (const auto &child : call.GetChildren()) children.push_back(child->Copy());
        expected = functions.BindScalarFunction(entry, std::move(children), error);
    }
    if (!expected) error.Throw();
    require(call.Equals(*expected), "Expand private builtin binding differs from its arguments");
}

NativePartitionContract expand_contract(d::ClientContext &context, d::LogicalOperator &root) {
    using O = d::LogicalOperatorType;
    require(root.type == O::LOGICAL_PROJECTION && root.children.size() == 1 && !root.types.empty(),
        "Expand requires its sealed nonzero output projection");
    // compile_native_task_region seals the business slots in their original
    // ordinal order. No extra computations or source columns may escape here.
    auto &projection = *root.children[0];
    require(projection.type == O::LOGICAL_PROJECTION && projection.children.size() == 1 &&
        root.expressions.size() == projection.expressions.size(), "Expand output projection shape");
    const auto projected = projection.GetColumnBindings();
    for (size_t i = 0; i < root.expressions.size(); ++i) {
        const auto &value = *root.expressions[i];
        require(value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            value.Cast<d::BoundColumnRefExpression>().Binding() == projected.at(i) &&
            value.GetReturnType().EqualsIncludingCollation(projection.types.at(i)),
            "Expand sealed output changed its ordinal/type");
    }
    auto &unnest = *projection.children[0];
    require(unnest.type == O::LOGICAL_UNNEST && unnest.children.size() == 1 &&
        unnest.expressions.size() == 1 &&
        unnest.expressions[0]->GetExpressionClass() == d::ExpressionClass::BOUND_UNNEST,
        "Expand requires exactly one native UNNEST");
    const auto &generated = unnest.expressions[0]->Cast<d::BoundUnnestExpression>();
    const auto &row_type = generated.GetReturnType();
    require(row_type.id() == d::LogicalTypeId::STRUCT &&
        d::StructType::GetChildCount(row_type) == projection.expressions.size(),
        "Expand generated struct width differs from output");
    require(bool(generated.Child()), "Expand has no projection list");
    const auto &list = expand_builtin(context, *generated.Child(), "list_value");
    require(!list.GetChildren().empty() && list.GetReturnType().id() == d::LogicalTypeId::LIST &&
        d::ListType::GetChildType(list.GetReturnType()).EqualsIncludingCollation(row_type),
        "Expand requires a nonempty homogeneous projection list");
    validate_expand_binding(context, list);
    for (const auto &row : list.GetChildren()) {
        const auto &pack = expand_builtin(context, *row, "struct_pack");
        require(pack.GetReturnType().EqualsIncludingCollation(row_type) &&
            pack.GetChildren().size() == projection.expressions.size(), "Expand projection row type/width");
        for (size_t i = 0; i < pack.GetChildren().size(); ++i) {
            const auto &field = pack.GetChildren()[i];
            require(field->GetReturnType().EqualsIncludingCollation(d::StructType::GetChildType(row_type, i)) &&
                !field->CanThrow() && !field->IsVolatile() && field->IsConsistent(),
                "Expand requires deterministic nonthrowing native projection fields");
        }
        validate_expand_binding(context, pack, true);
    }
    const auto generated_binding = d::ColumnBinding(unnest.Cast<d::LogicalUnnest>().unnest_index,
        d::ProjectionIndex(0));
    for (size_t i = 0; i < projection.expressions.size(); ++i) {
        const auto &extract = expand_builtin(context, *projection.expressions[i], "struct_extract_at");
        const auto &args = extract.GetChildren();
        require(args.size() == 2 && args[0]->GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            args[0]->Cast<d::BoundColumnRefExpression>().Binding() == generated_binding &&
            args[0]->GetReturnType().EqualsIncludingCollation(row_type) &&
            args[1]->GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT,
            "Expand output must extract its generated struct");
        const auto &ordinal = args[1]->Cast<d::BoundConstantExpression>().GetValue();
        require(ordinal.type() == d::LogicalType::BIGINT && !ordinal.IsNull() &&
            ordinal.GetValue<int64_t>() == int64_t(i + 1) &&
            extract.GetReturnType().EqualsIncludingCollation(d::StructType::GetChildType(row_type, i)),
            "Expand output field ordinal/type differs");
        validate_expand_binding(context, extract);
    }
    auto *seed = unnest.children[0].get();
    size_t depth = 0;
    while (seed->type == O::LOGICAL_PROJECTION || seed->type == O::LOGICAL_FILTER) {
        require(++depth < 128 && seed->children.size() == 1 && !seed->HasSideEffects() &&
            !seed->HasVolatileExpressions(), "Expand requires deterministic unary seed input");
        seed = seed->children[0].get();
    }
    std::vector<uint32_t> ports;
    require(row_local(*seed, ports) && ports.size() == 1 && !seed->HasSideEffects(),
        "Expand requires one fixed source input");
    return {NativePartitionScope::RowLocal, {}};
}

} // namespace lemo::native_fragment_detail
