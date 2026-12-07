#include "fragment_internal.hpp"
#include "lemo/native_planning/full_outer_join.hpp"
#include "lemo/native_planning/merge_row_id.hpp"
#include "lemo/native_planning/offset.hpp"
#include <duckdb/planner/expression_iterator.hpp>
#include "lemo/duckdb/semantic.hpp"
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <duckdb/planner/operator/logical_window.hpp>
#include <duckdb/main/connection.hpp>
#include <limits>
#include <iomanip>
#include <sstream>
#include <duckdb/planner/operator/logical_unnest.hpp>
#include <duckdb/planner/expression/bound_unnest_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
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
namespace lemo {
duckdb::unique_ptr<duckdb::Expression> bind_merge_target_row_id(duckdb::Connection &connection,
        duckdb::ColumnBinding binding) {
    namespace d = duckdb;
    register_native_offset_functions(connection);
    const auto number = [](int64_t value) -> d::unique_ptr<d::Expression> {
        return d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(value));
    };
    const auto arithmetic = [&](const char *name, d::unique_ptr<d::Expression> left,
            d::unique_ptr<d::Expression> right) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(std::move(left));
        arguments.push_back(std::move(right));
        return bind_native_scalar(connection, "main", name, std::move(arguments), true);
    };
    constexpr int64_t rows_per_partition = int64_t(1) << 33;
    auto partition = bind_native_scalar(connection, "main", "__lemo_task_partition_id_v1", {});
    auto ordinal = d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, binding);
    auto row_overflow = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,
        ordinal->Copy(), number(rows_per_partition));
    auto partition_overflow = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHANOREQUALTO,
        partition->Copy(), number(int64_t(1) << 30));
    auto overflow = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR,
        std::move(row_overflow), std::move(partition_overflow));
    auto error = bind_native_error(connection, d::make_uniq<d::BoundConstantExpression>(
        d::Value("MERGE target partition exceeds the row ID limit")));
    auto base = arithmetic("*", std::move(partition), number(rows_per_partition));
    auto value = arithmetic("+", std::move(base), arithmetic("-", std::move(ordinal), number(1)));
    return d::make_uniq<d::BoundCaseExpression>(std::move(overflow),
        bind_native_cast(connection, std::move(error), d::LogicalType::BIGINT), std::move(value));
}
} // namespace lemo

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

namespace {
void validate_generated_list(d::ClientContext &context, const d::Expression &expression,
        const d::LogicalType &row_type, bool merge) {
    const auto list_type = d::LogicalType::LIST(row_type);
    require(expression.GetReturnType().EqualsIncludingCollation(list_type), "Generated list type differs from output");
    if (merge && expression.GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT) {
        const auto &value = expression.Cast<d::BoundConstantExpression>().GetValue();
        require(!value.IsNull() && d::ListValue::GetChildren(value).empty(), "MERGE discard must produce an empty list");
        return;
    }
    const auto &list = expand_builtin(context, expression, "list_value");
    require(!list.GetChildren().empty() && (!merge || list.GetChildren().size() <= 2),
        "Generated projection has an invalid row count");
    validate_expand_binding(context, list);
    for (const auto &row : list.GetChildren()) {
        const auto &pack = expand_builtin(context, *row, "struct_pack");
        require(pack.GetReturnType().EqualsIncludingCollation(row_type) &&
            pack.GetChildren().size() == d::StructType::GetChildCount(row_type), "Generated projection row type or width differs");
        for (size_t i = 0; i < pack.GetChildren().size(); ++i) {
            const auto &field = pack.GetChildren()[i];
            require(field->GetReturnType().EqualsIncludingCollation(d::StructType::GetChildType(row_type, i)),
                "Generated projection field type differs");
            if (!merge)
                require(!field->CanThrow() && !field->IsVolatile() && field->IsConsistent(),
                    "Expand requires deterministic nonthrowing native projection fields");
        }
        validate_expand_binding(context, pack, true);
    }
}

const d::BoundCaseExpression &single_merge_case(const d::Expression &expression) {
    require(expression.GetExpressionClass() == d::ExpressionClass::BOUND_CASE, "MERGE requires a presence CASE");
    const auto &value = expression.Cast<d::BoundCaseExpression>();
    require(value.CaseChecks().size() == 1 && value.CaseChecks().front().when_expr &&
        value.CaseChecks().front().then_expr && value.ElseExpression() &&
        value.CaseChecks().front().when_expr->GetReturnType() == d::LogicalType::BOOLEAN,
        "MERGE presence CASE requires one Boolean condition and two results");
    return value;
}

void validate_merge_group(d::ClientContext &context, const d::Expression &expression,
        const d::LogicalType &row_type) {
    if (expression.GetExpressionClass() != d::ExpressionClass::BOUND_CASE) {
        require(expression.GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT,
            "An empty MERGE action group must produce a constant empty list");
        validate_generated_list(context, expression, row_type, true);
        return;
    }
    const auto &group = expression.Cast<d::BoundCaseExpression>();
    require(group.ElseExpression() && group.ElseExpression()->GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT &&
        !group.CaseChecks().empty(), "MERGE action group requires an empty default");
    validate_generated_list(context, *group.ElseExpression(), row_type, true);
    for (const auto &branch : group.CaseChecks()) {
        require(branch.when_expr && branch.then_expr && branch.when_expr->GetReturnType() == d::LogicalType::BOOLEAN,
            "MERGE action requires a Boolean condition and a row list");
        validate_generated_list(context, *branch.then_expr, row_type, true);
    }
}

void validate_merge_actions(d::ClientContext &context, const d::Expression &expression,
        const d::LogicalType &row_type) {
    const auto &source = single_merge_case(expression);
    const auto &with_source = single_merge_case(*source.CaseChecks().front().then_expr);
    const auto &without_source = single_merge_case(*source.ElseExpression());
    require(with_source.CaseChecks().front().when_expr->Equals(*without_source.CaseChecks().front().when_expr),
        "MERGE branches disagree on target presence");
    validate_merge_group(context, *with_source.CaseChecks().front().then_expr, row_type);
    validate_merge_group(context, *with_source.ElseExpression(), row_type);
    validate_merge_group(context, *without_source.CaseChecks().front().then_expr, row_type);
    require(without_source.ElseExpression()->GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT,
        "MERGE without a source or target row must produce an empty list");
    validate_generated_list(context, *without_source.ElseExpression(), row_type, true);
}
NativePartitionContract validate_merge_guard(d::LogicalOperator &filter,
        const d::Expression &actions, const MergeGuardBindings &expected) {
    using O = d::LogicalOperatorType;
    require(filter.type == O::LOGICAL_FILTER && filter.expressions.size() == 1 &&
        filter.children.size() == 1, "MERGE cardinality requires one filter");
    auto &window = *filter.children.front();
    require(window.type == O::LOGICAL_WINDOW && window.expressions.size() == 1 &&
        window.children.size() == 1 && window.expressions.front()->GetExpressionClass() == d::ExpressionClass::BOUND_WINDOW,
        "MERGE cardinality requires one input window");

    const auto &source_case = single_merge_case(actions);
    const auto &source_branch = source_case.CaseChecks().front();
    const auto &target_branch = single_merge_case(*source_branch.then_expr).CaseChecks().front();
    auto matched = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,
        source_branch.when_expr->Copy(), target_branch.when_expr->Copy());
    const auto &count = window.expressions.front()->Cast<d::BoundWindowExpression>();
    const auto &native_count = expected.count->Cast<d::BoundAggregateExpression>();
    require(count.GetReturnType() == d::LogicalType::BIGINT && count.AggregateFunction() &&
        *count.AggregateFunction() == native_count.Function() && !count.WindowFunction() &&
        !count.BindInfo() && !native_count.BindInfo() && count.Filter() && count.Filter()->Equals(*matched) &&
        count.GetChildren().empty() && count.Partitions().size() == 1 && count.OrderBy().empty() &&
        !count.IgnoreNulls() && !count.Distinct() && count.ArgOrders().empty() &&
        count.WindowStart() == d::WindowBoundary::UNBOUNDED_PRECEDING &&
        count.WindowEnd() == d::WindowBoundary::UNBOUNDED_FOLLOWING &&
        count.WindowExclude() == d::WindowExcludeMode::NO_OTHER,
        "MERGE cardinality requires the original whole-group count of matched rows");

    auto duplicate = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_GREATERTHAN,
        d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT,
            d::ColumnBinding(window.Cast<d::LogicalWindow>().window_index, d::ProjectionIndex(0))),
        d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
    auto invalid = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_AND,
        std::move(matched), std::move(duplicate));
    auto guard = d::make_uniq<d::BoundCaseExpression>(std::move(invalid),
        expected.failure->Copy(),
        d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true)));
    require(filter.expressions.front()->Equals(*guard), "MERGE cardinality filter differs from its matched-row guard");

    const auto &key = *count.Partitions().front();
    require(key.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
        key.GetReturnType() == d::LogicalType::BIGINT, "MERGE cardinality requires a direct BIGINT row ID");
    const auto contract = hash_window_partition(window, false);
    require(contract.scope == NativePartitionScope::HashWindow && contract.keys.size() == 1,
        "MERGE cardinality requires a complete source row ID group");
    return contract;
}

}

static NativePartitionContract generated_projection_contract(d::ClientContext &context, d::LogicalOperator &root,
        bool merge, const MergeGuardBindings *cardinality = nullptr) {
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
    if (merge) validate_merge_actions(context, *generated.Child(), row_type);
    else validate_generated_list(context, *generated.Child(), row_type, false);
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
    if (cardinality) return validate_merge_guard(*seed, *generated.Child(), *cardinality);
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

NativePartitionContract expand_contract(d::ClientContext &context, d::LogicalOperator &root) {
    return generated_projection_contract(context, root, false);
}

MergeTargetIdBindings bind_merge_target_id_proof(d::Connection &connection) {
    return {native_full_join_row_number(connection),
        bind_merge_target_row_id(connection, d::ColumnBinding(d::TableIndex(0), d::ProjectionIndex(0)))};
}

NativePartitionContract merge_target_id_contract(d::LogicalOperator &root, const MergeTargetIdBindings &proof) {
    using O = d::LogicalOperatorType;
    require(root.type == O::LOGICAL_PROJECTION && root.children.size() == 1 && !root.expressions.empty(),
        "MERGE target ID requires a sealed output projection");
    auto &project = *root.children.front();
    require(project.type == O::LOGICAL_PROJECTION && project.children.size() == 1 &&
        project.expressions.size() == root.expressions.size(), "MERGE target ID projection shape");
    const auto projected = project.GetColumnBindings();
    for (size_t index = 0; index < root.expressions.size(); ++index) {
        const auto &value = *root.expressions[index];
        require(value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF &&
            value.Cast<d::BoundColumnRefExpression>().Binding() == projected[index] &&
            value.GetReturnType().EqualsIncludingCollation(project.types[index]),
            "MERGE target ID output ordinal changed");
    }
    auto &window = *project.children.front();
    require(window.type == O::LOGICAL_WINDOW && window.children.size() == 1 && window.expressions.size() == 1 &&
        window.expressions.front()->Equals(*proof.numbering), "MERGE target ID requires native partition-local row numbering");
    auto &seed = *window.children.front();
    const auto bindings = seed.GetColumnBindings();
    const auto ordinal = d::ColumnBinding(window.Cast<d::LogicalWindow>().window_index, d::ProjectionIndex(0));
    auto expected = proof.identity->Copy();
    d::ExpressionIterator::VisitExpressionMutable<d::BoundColumnRefExpression>(expected, [&](auto &, auto &node) {
        node = d::make_uniq<d::BoundColumnRefExpression>(d::LogicalType::BIGINT, ordinal);
    });
    require(project.expressions.front()->Equals(*expected), "MERGE target ID formula changed");
    for (size_t index = 1; index < project.expressions.size(); ++index) {
        const auto &value = *project.expressions[index];
        if (value.GetExpressionClass() == d::ExpressionClass::BOUND_COLUMN_REF) {
            const auto &column = value.Cast<d::BoundColumnRefExpression>();
            require(!column.Depth() && std::find(bindings.begin(), bindings.end(), column.Binding()) != bindings.end(),
                "MERGE target ID projection references a foreign input");
        } else {
            require(value.GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT &&
                value.GetReturnType() == d::LogicalType::BOOLEAN, "MERGE target ID projection contains an unsupported expression");
            const auto &marker = value.Cast<d::BoundConstantExpression>().GetValue();
            require(!marker.IsNull() && marker.GetValue<bool>(), "MERGE target presence is not true");
        }
    }
    std::vector<uint32_t> ports;
    require(row_local(seed, ports) && ports.size() == 1 && !seed.HasSideEffects(),
        "MERGE target ID requires one complete input Task partition");
    return {NativePartitionScope::RowLocal, {}};
}

MergeGuardBindings bind_merge_guard(d::Connection &connection) {
    auto count = bind_native_aggregate(connection, "main", "count_star", {});
    auto error = bind_native_error(connection, d::make_uniq<d::BoundConstantExpression>(
        d::Value("MERGE_CARDINALITY_VIOLATION: multiple source rows matched the same target row")));
    return {std::move(count), bind_native_cast(connection, std::move(error), d::LogicalType::BOOLEAN)};
}

NativePartitionContract merge_actions_contract(d::ClientContext &context, d::LogicalOperator &root,
        const MergeGuardBindings *cardinality) {
    return generated_projection_contract(context, root, true, cardinality);
}

} // namespace lemo::native_fragment_detail
