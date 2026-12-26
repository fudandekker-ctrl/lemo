#include "lemo/duckdb/semantic.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <core_functions/scalar/string_functions.hpp>
#include <duckdb/planner/expression_iterator.hpp>
#include <duckdb/planner/bound_result_modifier.hpp>
#include <duckdb/parser/statement/logical_plan_statement.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/operator/logical_empty_result.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_columnref_expression.hpp>

#include <duckdb/execution/expression_executor.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/lambda_functions.hpp>
#include <duckdb/function/scalar/generic_common.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <stdexcept>
#include <tuple>
#include <duckdb/function/window/value_functions.hpp>
#include <duckdb/planner/expression/bound_window_expression.hpp>
#include <unordered_map>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/binder.hpp>
#include <duckdb/parser/expression/operator_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>

namespace lemo {
namespace d = duckdb;
namespace {
void require(bool condition, const char *message) {
    if (!condition) throw std::invalid_argument(message);
}
// Expose native preparation for already-bound children. The parser and
// relational binder remain outside this Task-local adapter.
class NativeInBinder final : public d::ExpressionBinder {
public:
    NativeInBinder(d::Binder &binder, d::ClientContext &context) : ExpressionBinder(binder, context) {}
    d::LogicalType prepare(d::vector<d::unique_ptr<d::Expression>> &children) {
        d::OperatorExpression operation(d::ExpressionType::COMPARE_IN);
        return ResolveOperatorType(operation, children);
    }
};
}
std::optional<d::LogicalType> find_native_unpivot_type(d::Connection &connection, const std::vector<d::LogicalType> &types) {
    for (const auto &type : types) require(type.IsComplete(), "native Unpivot type is incomplete");
    std::optional<d::LogicalType> result;
    connection.context->RunFunctionInTransaction([&] {
        auto common = types.empty() ? d::LogicalType::SQLNULL : types[0];
        for (size_t i = 1; i < types.size(); ++i) {
            if (!d::LogicalType::TryGetMaxLogicalType(*connection.context, common, types[i], common)) return;
        }
        result = d::LogicalType::NormalizeType(common);
    });
    return result;
}
d::LogicalType find_native_set_operation_type(d::Connection &connection, const std::vector<d::LogicalType> &types,
    bool can_contain_nulls) {
    require(!types.empty(), "native set-operation types are empty");
    for (const auto &type : types) require(type.IsComplete(), "native set-operation type is incomplete");
    auto result = types[0];
    connection.context->RunFunctionInTransaction([&] {
        for (size_t i = 1; i < types.size(); ++i)
            result = d::LogicalType::ForceMaxLogicalType(*connection.context, result, types[i]);
        if (!can_contain_nulls && d::ExpressionBinder::ContainsNullType(result))
            result = d::ExpressionBinder::ExchangeNullType(result);
    });
    return result;
}
std::optional<d::LogicalType> find_native_subquery_comparison_type(d::Connection &connection,
    const d::LogicalType &left, const d::LogicalType &right) {
    require(left.IsComplete() && right.IsComplete(), "native subquery comparison input type is incomplete");
    std::optional<d::LogicalType> result;
    connection.context->RunFunctionInTransaction([&] {
        d::LogicalType target;
        if (d::LogicalType::TryGetMaxLogicalType(*connection.context, left, right, target))
            result = std::move(target);
    });
    return result;
}
NativeExpressionProperties native_expression_properties(const d::Expression &expression) {
    NativeExpressionProperties properties{expression.GetReturnType(), expression.IsFoldable(), expression.IsConsistent(),
        expression.IsVolatile(), expression.CanThrow()};
    // DuckDB BoundAggregateExpression only overrides IsVolatile/IsFoldable:
    // IsConsistent/CanThrow otherwise inspect children, not the aggregate's
    // own callbacks. Inspect aggregate occurrences beneath wrappers in legal
    // bound trees (the SQL binder rejects nested aggregate arguments).
    d::ExpressionIterator::VisitExpression<d::BoundAggregateExpression>(expression, [&](const auto &aggregate) {
        properties.consistent &= aggregate.Function().GetStability() == d::FunctionStability::CONSISTENT;
        // Error metadata does not cover every init/combine/import/finalize
        // callback. No no-throw proof is published for aggregate computation.
        properties.can_throw = true;
    });
    return properties;
}
NativeAggregateProperties native_aggregate_properties(const d::BoundAggregateExpression &expression) {
    const auto &function = expression.Function();
    NativeAggregateProperties result{native_expression_properties(expression), {}, function.GetStability(),
        function.GetErrorMode(), function.GetOrderDependent(), function.GetDistinctDependent(),
        function.HasStateCombineCallback(), expression.IsDistinct(), bool(expression.GetFilter()),
        expression.GetOrderBys() && !expression.GetOrderBys()->orders.empty()};
    // Binding can consume arguments and insert casts. Report its actual tree,
    // never a guessed common type or the original unresolved argument list.
    for (const auto &child : expression.GetChildren()) result.argument_types.push_back(child->GetReturnType());
    return result;
}
d::Value evaluate_native_empty_aggregate(d::Connection &connection, const d::BoundAggregateExpression &aggregate,
    const std::vector<d::LogicalType> &argument_types) {
    auto expression = aggregate.Copy();
    d::vector<d::LogicalType> types(argument_types.begin(), argument_types.end());
    d::vector<d::ColumnBinding> bindings;
    // A dummy unused field is a native empty-table Schema, not a data row.
    if (types.empty()) types.push_back(d::LogicalType::BOOLEAN);
    for (size_t index = 0; index < types.size(); ++index)
        bindings.emplace_back(d::TableIndex(1), d::ProjectionIndex(index));
    d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(expression,
        [&](d::BoundReferenceExpression &reference, d::unique_ptr<d::Expression> &node) {
            const auto index = reference.Index();
            require(index < argument_types.size() && reference.GetReturnType().EqualsIncludingCollation(argument_types[index]),
                "empty aggregate argument slot/type mismatch");
            node = d::make_uniq<d::BoundColumnRefExpression>(reference.GetReturnType(), bindings[index]);
        });
    d::vector<d::unique_ptr<d::Expression>> calls;
    calls.push_back(std::move(expression));
    auto root = d::make_uniq<d::LogicalAggregate>(d::TableIndex(2), d::TableIndex(3), std::move(calls));
    root->children.push_back(d::make_uniq<d::LogicalEmptyResult>(types, bindings));
    root->ResolveOperatorTypes();
    auto result = connection.Query(d::make_uniq<d::LogicalPlanStatement>(std::move(root)));
    result->Complete();
    if (result->HasError()) result->ThrowError();
    require(result->RowCount() == 1, "native empty aggregate must return exactly one row");
    auto value = result->Collection().GetValue(0, 0);
    require(value.type().EqualsIncludingCollation(aggregate.GetReturnType()), "native empty aggregate result type changed");
    return value;
}
d::unique_ptr<d::Expression> bind_native_scalar(d::Connection &connection,
    const std::string &schema, const std::string &name,
    d::vector<d::unique_ptr<d::Expression>> arguments, bool is_operator) {
    require(!name.empty(), "native semantic function name is empty");
    for (const auto &argument : arguments) require(bool(argument), "native semantic argument is missing");
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        d::FunctionBinder binder(*connection.context);
        result = binder.BindScalarFunction(d::Identifier(schema), d::Identifier(name),
            std::move(arguments), is_operator);
    });
    require(bool(result), "native semantic binding produced no expression");
    return result;
}
d::unique_ptr<d::Expression> bind_native_error(d::Connection &connection, d::unique_ptr<d::Expression> message) {
    require(message && message->GetReturnType() == d::LogicalType::VARCHAR, "native error requires a VARCHAR message");
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
            d::QualifiedName("system", "main", "error"));
        auto function = entry.functions.GetFunctionByArguments(*connection.context, {d::LogicalType::VARCHAR});
        require(bool(function), "native system error overload is unavailable");
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(std::move(message));
        d::FunctionBinder binder(*connection.context);
        result = binder.BindScalarFunction(function, std::move(arguments), false);
    });
    require(bool(result), "native system error binding produced no expression");
    return result;
}
namespace {
auto callbacks(const d::WindowFunctionCallbacks &f){return std::tie(f.bind,f.bounds,f.sharing,f.global,f.local,f.sink,f.finalize,f.evaluate,f.can_stream,f.streaming_state,f.stream,f.serialize,f.deserialize);}
auto properties(const d::WindowFunctionProperties &p){return std::tie(p.stability,p.null_handling,p.errors,p.collation_handling,p.can_distinct,p.can_filter,p.can_order_by,p.can_exclude,p.can_ignore_nulls);}
d::WindowFunction value_builtin(d::ExpressionType kind) {
    if(kind==d::ExpressionType::WINDOW_LEAD)return d::LeadFun::GetFunction();
    if(kind==d::ExpressionType::WINDOW_LAG)return d::LagFun::GetFunction();
    if(kind==d::ExpressionType::WINDOW_LAST_VALUE)return d::LastValueFun::GetFunction();
    if (kind == d::ExpressionType::WINDOW_NTH_VALUE) return d::NthValueFun::GetFunction();
    throw std::invalid_argument("unsupported native value-window kernel");
}
} // namespace
void validate_native_value_window_kernel(const d::BoundWindowExpression &window,const d::LogicalType &type,bool ignore,d::ExpressionType kind){
    const auto expected=value_builtin(kind);const auto &fn=window.WindowFunction();
    if(!fn || window.AggregateFunction() || fn->window_enum!=expected.window_enum ||
        callbacks(fn->GetCallbacks())!=callbacks(expected.GetCallbacks()) || properties(fn->GetProperties())!=properties(expected.GetProperties()) ||
        !window.GetReturnType().EqualsIncludingCollation(type) || window.IgnoreNulls()!=ignore || window.GetChildren().size()!=(kind==d::ExpressionType::WINDOW_LAST_VALUE?size_t(1):kind==d::ExpressionType::WINDOW_NTH_VALUE?size_t(2):size_t(3)))
        throw std::invalid_argument("native NthValue is not the fixed builtin value-window implementation");
}
void validate_native_nth_value_window(const d::BoundWindowExpression &window) {
    validate_native_value_window_kernel(window,window.GetReturnType(),window.IgnoreNulls(),d::ExpressionType::WINDOW_NTH_VALUE);
    if(!window.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(window.GetReturnType()) ||
        window.GetChildren()[1]->GetReturnType()!=d::LogicalType::BIGINT)
        throw std::invalid_argument("native NthValue Window argument types differ from its fixed kernel");
}
void validate_native_last_value_window(const d::BoundWindowExpression &window) {
    validate_native_value_window_kernel(window,window.GetReturnType(),window.IgnoreNulls(),d::ExpressionType::WINDOW_LAST_VALUE);
    if(!window.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(window.GetReturnType()))
        throw std::invalid_argument("native LastValue Window argument type changed");
}
void validate_native_lead_lag_window(const d::BoundWindowExpression &window) {
    const auto kind=window.WindowFunction() && window.WindowFunction()->window_enum==d::ExpressionType::WINDOW_LEAD?
        d::ExpressionType::WINDOW_LEAD:d::ExpressionType::WINDOW_LAG;
    validate_native_value_window_kernel(window,window.GetReturnType(),window.IgnoreNulls(),kind);
    if(!window.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(window.GetReturnType()) ||
        window.GetChildren()[1]->GetReturnType()!=d::LogicalType::BIGINT ||
        !window.GetChildren()[2]->GetReturnType().EqualsIncludingCollation(window.GetReturnType()))
        throw std::invalid_argument("native Lead/Lag kernel argument types changed");
}
bool native_try_child_is_repeatable(d::Connection &connection, const d::Expression &expression) {
    d::shared_ptr<const d::ScalarFunction> error;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
            d::QualifiedName("system", "main", "error"));
        error = entry.functions.GetFunctionByArguments(*connection.context, {d::LogicalType::VARCHAR});
    });
    require(bool(error), "native TRY requires its system error identity");
    std::unordered_map<std::string, d::ScalarFunctionSet> lambda_functions;
    const auto propagated_lambda_volatility = [&](const d::BoundScalarFunction &actual) {
        const auto &name = actual.GetName().GetIdentifierName();
        // These fixed stateless wrappers propagate their executable lambda's
        // volatility at bind/restore time. Qualify their native identity before
        // distinguishing that propagation from intrinsically volatile work.
        if (name != "invoke" && name != "list_transform" && name != "list_filter" && name != "list_reduce") return false;
        auto found = lambda_functions.find(name);
        if (found == lambda_functions.end()) {
            connection.context->RunFunctionInTransaction([&] {
                auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
                    d::QualifiedName("system", "main", actual.GetName()));
                found = lambda_functions.emplace(name, entry.functions).first;
            });
        }
        for (const auto &prototype : found->second.functions) {
            if (prototype->GetStability() == d::FunctionStability::VOLATILE ||
                    !(actual.GetCallbacks() == prototype->GetCallbacks())) continue;
            auto properties = actual.GetProperties();
            properties.stability = prototype->GetStability();
            if (properties == prototype->GetProperties()) return true;
        }
        return false;
    };
    const auto repeatable = [&](const auto &self, const d::Expression &node) -> bool {
        if (node.GetExpressionClass() == d::ExpressionClass::BOUND_SUBQUERY) return false;
        const auto *function = dynamic_cast<const d::BoundFunctionExpression *>(&node);
        const bool has_lambda = function && function->Function().HasBindLambdaCallback();
        if (function) {
            const auto &actual = function->Function();
            if (actual.GetStability() == d::FunctionStability::VOLATILE) {
                // error.cpp marks this pure throw volatile to prevent folding
                // and movement. Preserve that flag in the actual plan. Only
                // identical native callbacks/properties/signature qualify;
                // an error-named UDF or volatile message does not qualify.
                const bool pure_error = actual.GetName() == error->GetName() && !function->BindInfo() &&
                        actual.GetReturnType() == error->GetReturnType() &&
                        actual.GetDefinition() &&
                        actual.GetDefinition()->GetSignature().IsSameOverload(error->GetSignature()) &&
                        actual.GetLogicalArguments() == d::vector<d::LogicalType>{d::LogicalType::VARCHAR} &&
                        actual.GetCallbacks() == error->GetCallbacks() &&
                        actual.GetProperties() == error->GetProperties() &&
                        function->GetChildren().size() == 1 &&
                        function->GetChildren()[0]->GetReturnType() == d::LogicalType::VARCHAR;
                if (!pure_error && !(has_lambda && propagated_lambda_volatility(actual))) return false;
            }
            if (has_lambda) {
                if (!function->BindInfo()) return false;
                const auto body = function->BindInfo()->Cast<d::LambdaFunctionData>().GetLambdaExpression();
                if (body && !self(self, *body)) return false;
            }
        } else if (const auto *lambda = dynamic_cast<const d::BoundLambdaExpression *>(&node)) {
            if (!lambda->LambdaExpr() || !self(self, *lambda->LambdaExpr())) return false;
            for (const auto &capture : lambda->Captures()) if (!self(self, *capture)) return false;
            return true;
        } else {
            // These nodes only inherit volatility from their children. Keep
            // the original rejection for unknown native volatile node kinds.
            switch (node.GetExpressionClass()) {
            // Bound casts and comparisons are scalar function expressions in DuckDB 2.0.
            case d::ExpressionClass::BOUND_CASE: case d::ExpressionClass::BOUND_CONJUNCTION:
            case d::ExpressionClass::BOUND_OPERATOR: break;
            default: if (node.IsVolatile()) return false; break;
            }
        }
        bool safe = true;
        d::ExpressionIterator::EnumerateChildren(node, [&](const d::Expression &child) {
            // The executable body was checked through LambdaFunctionData,
            // as in native IsVolatile. Do not walk its retained serde copy
            // twice at every nesting level; captures remain real arguments.
            const auto *lambda = has_lambda ? dynamic_cast<const d::BoundLambdaExpression *>(&child) : nullptr;
            if (lambda) {
                for (const auto &capture : lambda->Captures()) if (!self(self, *capture)) safe = false;
            } else if (!self(self, child)) safe = false;
        });
        return safe;
    };
    return repeatable(repeatable, expression);
}
d::unique_ptr<d::Expression> bind_native_struct(d::Connection &connection, const std::vector<std::string> &names,
    d::vector<d::unique_ptr<d::Expression>> values) {
    require(names.size() == values.size(), "native struct names/values differ");
    for (const auto &value : values) require(bool(value), "native struct value is missing");
    // Logical schema names can exceed named STRUCT's native invariants.
    // Use the native unnamed physical counterpart; the planner carries names
    // in its validated positional Schema attachment.
    d::identifier_set_t seen;
    bool needs_tuple = false;
    for (const auto &name : names) if (name.empty() || !seen.insert(d::Identifier(name)).second) needs_tuple = true;
    if (needs_tuple) return bind_native_scalar(connection, "main", "row", std::move(values));
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
            d::QualifiedName(d::Identifier("system"), d::Identifier("main"), d::Identifier("struct_pack")));
        require(entry.functions.Size() == 1, "native struct_pack overload set changed");
        // Use the catalog definition's native kwargs signature. Replacing it
        // with a positional signature breaks FunctionSerializer lookup when
        // an independent engine restores the bound definition.
        d::vector<d::pair<d::Identifier, d::unique_ptr<d::Expression>>> arguments;
        for (size_t i = 0; i < names.size(); ++i) arguments.emplace_back(d::Identifier(names[i]), std::move(values[i]));
        d::FunctionBinder binder(*connection.context);
        d::ErrorData error;
        result = binder.BindScalarFunction(entry, std::move(arguments), error);
        if (!result) error.Throw();
    });
    return result;
}
d::unique_ptr<d::Expression> bind_native_cast(d::Connection &connection,
    d::unique_ptr<d::Expression> expression, const d::LogicalType &target, bool try_cast) {
    require(bool(expression), "native semantic cast input is missing");
    require(target.IsComplete(), "native semantic cast target is incomplete");
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        result = d::BoundCastExpression::AddCastToType(*connection.context, std::move(expression), target, try_cast);
    });
    return result;
}
bool native_dialect_transforms_key(d::ClientContext &context, const d::LogicalType &type, ComparisonKeyUse use) {
    return type.id() == d::LogicalTypeId::VARCHAR && d::StringType::GetCollation(type).empty() &&
        dialect_profile(binding_dialect(context)).comparison.key(use) == ComparisonKeyPolicy::RtrimSpace;
}
namespace {
// Spark 4.0.1 UTF8String::trimRight skips only U+0020. The unary DuckDB
// overload removes all Unicode space separators. Bind the fixed binary
// overload and leave the SQL value in its original slot for projection.
bool apply_dialect_key(d::ClientContext &context, d::unique_ptr<d::Expression> &key, ComparisonKeyUse use) {
    if (!native_dialect_transforms_key(context, key->GetReturnType(), use)) return false;
    auto function = *d::RtrimFun::GetFunctions().GetFunctionByOffset(1);
    function.SetName("rtrim");
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(std::move(key));
    arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(" ")));
    d::FunctionBinder binder(context);
    key = binder.BindScalarFunction(function, std::move(arguments), false);
    return true;
}
} // namespace
bool apply_native_comparison_key(d::ClientContext &context, d::unique_ptr<d::Expression> &key, ComparisonKeyUse use) {
    require(key && key->GetReturnType().IsComplete(), "native comparison key is missing or incomplete");
    // Keep the type alive when the binder replaces the input expression.
    const auto type = key->GetReturnType();
    const bool transformed = apply_dialect_key(context, key, use);
    return d::ExpressionBinder::PushCollation(context, key, type) || transformed;
}
d::unique_ptr<d::Expression> bind_native_comparison(d::Connection &connection, d::unique_ptr<d::Expression> left,
    d::unique_ptr<d::Expression> right, d::ExpressionType operation) {
    require(bool(left) && bool(right), "native comparison operand is missing");
    const auto type = left->GetReturnType();
    require(type.IsComplete() && type.EqualsIncludingCollation(right->GetReturnType()), "native comparison requires identically typed operands");
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        require(d::BoundComparisonExpression::IsComparison(operation), "invalid native comparison operation");
        const auto common = d::BoundComparisonExpression::BindComparison(*connection.context, type, type, operation);
        require(common.EqualsIncludingCollation(type), "native comparison requires explicit operand casts");
        const bool ordering = operation == d::ExpressionType::COMPARE_LESSTHAN ||
            operation == d::ExpressionType::COMPARE_LESSTHANOREQUALTO ||
            operation == d::ExpressionType::COMPARE_GREATERTHAN ||
            operation == d::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
        const auto use = ordering ? ComparisonKeyUse::Ordering : ComparisonKeyUse::Equality;
        apply_native_comparison_key(*connection.context, left, use);
        apply_native_comparison_key(*connection.context, right, use);
        result = d::BoundComparisonExpression::Create(operation,std::move(left),std::move(right));
    });
    return result;
}
d::unique_ptr<d::Expression> bind_native_in(d::Connection &connection,
    d::vector<d::unique_ptr<d::Expression>> children) {
    require(!children.empty(), "native In requires a value expression");
    require(bool(children[0]), "native In value is missing");
    const auto type = children[0]->GetReturnType();
    require(type.IsComplete(), "native In input type is incomplete");
    for (const auto &child : children)
        require(bool(child) && type.EqualsIncludingCollation(child->GetReturnType()), "native In requires identically typed operands");
    if (children.size() == 1) return d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false));
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto binder = d::Binder::CreateBinder(*connection.context);
        NativeInBinder in_binder(*binder, *connection.context);
        // ResolveOperatorType already pushes DuckDB collation for IN.
        for (auto &child : children) apply_dialect_key(*connection.context, child, ComparisonKeyUse::Equality);
        const auto result_type = in_binder.prepare(children);
        auto in = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::COMPARE_IN, result_type);
        in->GetChildrenMutable() = std::move(children);
        result = std::move(in);
    });
    return result;
}
d::unique_ptr<d::BoundAggregateExpression> bind_native_aggregate(d::Connection &connection,
    const std::string &schema, const std::string &name,
    d::vector<d::unique_ptr<d::Expression>> arguments, d::unique_ptr<d::Expression> filter, bool distinct) {
    require(!name.empty(), "native semantic aggregate name is empty");
    d::vector<d::pair<d::Identifier, d::unique_ptr<d::Expression>>> parameters;
    for (auto &argument : arguments) {
        require(bool(argument), "native semantic argument is missing");
        parameters.emplace_back(d::Identifier(), std::move(argument));
    }
    d::unique_ptr<d::BoundAggregateExpression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry = d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(*connection.context,
            d::QualifiedName(d::Identifier("system"), d::Identifier(schema), d::Identifier(name)));
        d::FunctionBinder binder(*connection.context);
        d::ErrorData error;
        result = binder.BindAggregateFunction(entry, std::move(parameters), error, std::move(filter),
            distinct ? d::AggregateType::DISTINCT : d::AggregateType::NON_DISTINCT);
        if (!result) error.Throw();
    });
    require(bool(result), "native semantic aggregate binding produced no expression");
    return result;
}
d::unique_ptr<d::BoundAggregateExpression> export_native_aggregate_state(d::Connection &connection,
    d::unique_ptr<d::BoundAggregateExpression> expression) {
    require(bool(expression), "native semantic aggregate is missing");
    // This exports an engine state definition. Distribution eligibility,
    // boundary encoding and complete-group requirements remain PP decisions.
    d::unique_ptr<d::BoundAggregateExpression> result;
    connection.context->RunFunctionInTransaction([&] {
        result = d::ExportAggregateFunction::Bind(std::move(expression));
    });
    return result;
}
d::Value evaluate_native_constant(d::Connection &connection, const d::Expression &expression) {
    const auto properties = native_expression_properties(expression);
    require(properties.foldable && properties.consistent && !properties.volatile_expression,
        "native semantic expression is not a deterministic constant");
    d::Value result;
    connection.context->RunFunctionInTransaction([&] {
        result = d::ExpressionExecutor::EvaluateScalar(*connection.context, expression);
    });
    return result;
}
} // namespace lemo
