#include "udf_context.hpp"
#include "mapped_scalar.hpp"
#include "../shared/binding_selection.hpp"
#include <core_functions/scalar/blob_functions.hpp>
#include <core_functions/scalar/date_functions.hpp>
#include "native_read_validation_trace.hpp"
#include <limits>
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"

#include <cmath>
#include <duckdb/common/value_operations/value_operations.hpp>
#include "lemo/native_planning/catalyst_like.hpp"
#include "lemo/native_planning/catalyst_normalize_floating.hpp"
#include "lemo/native_planning/catalyst_map.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/native_planning/catalyst_string_predicate.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/native_planning/catalyst_math.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include <duckdb/planner/expression/expression_barrier.hpp>
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/bitwise_expressions.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/in_subquery.hpp"
#include "lemo/catalyst/expressions/dynamic_pruning.hpp"
#include "lemo/catalyst/expressions/generators.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/native_planning/catalyst_least.hpp"
#include "lemo/native_planning/catalyst_element_at.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/transform_expression.hpp"
#include <duckdb/planner/expression_iterator.hpp>
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include "lemo/catalyst/expressions/complex_type_extractors.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/common/exception/binder_exception.hpp>
#include <duckdb/common/error_data.hpp>
#include <duckdb/common/type_visitor.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <duckdb/function/scalar/list_functions.hpp>
#include <duckdb/main/settings.hpp>

namespace lemo {
namespace c = catalyst;
namespace d = duckdb;
namespace {
// The existing Catalyst nodes freeze the semantic arguments (including
// MIME chunking). Only their native expression builders are selected here.
enum class LocalOp { Base64, LastDay };
using binding_detail::FixedScalar;
using binding_detail::ScalarParameter;
using binding_detail::ScalarResult;
constexpr FixedScalar base64_kernel{"to_base64",
    {binding_detail::single_function_family<d::ToBase64Fun::GetFunction>,
        {{ScalarParameter::PlainBlob}, ScalarResult::PlainText}, binding_detail::strict_infallible}};
constexpr FixedScalar last_day_kernel{"last_day", {d::LastDayFun::GetFunctions,
    {{ScalarParameter::PlainDate}, ScalarResult::PlainDate}, binding_detail::strict_fallible, {}, false,
    binding_detail::ScalarBindData::None, binding_detail::ScalarFamilyCheck::SelectedOverload}};
struct LocalProvider {
    FixedScalar scalar;
    bool chunked = false;
    constexpr bool valid_for(LocalOp op) const {
        return scalar.valid_for(op) && scalar.mapped.signature.arity() == 1 && (!chunked || op == LocalOp::Base64);
    }
};
constexpr udf::LogicalUdf<LocalOp> local_ops[] = {
    {LocalOp::Base64, "BASE64", 1, 1, udf::domains(udf::Domain::Standard, udf::Domain::Chunked)},
    {LocalOp::LastDay, "LAST_DAY", 1, 1},
};
constexpr udf::PhysicalUdf<LocalOp, LocalProvider> local_providers[] = {
    {LocalOp::Base64, {base64_kernel}},
    {LocalOp::Base64, {base64_kernel, true}, {udf::Domain::Chunked}},
    {LocalOp::LastDay, {last_day_kernel}},
};
static_assert(udf::complete(local_ops, local_providers));
const LocalProvider &local_provider(d::Connection &connection, LocalOp op, bool chunked = false) {
    return udf::select(udf::lookup(local_ops, op), 1, {binding_detail::udf_dialect(connection),
        chunked ? udf::Domain::Chunked : udf::Domain::Standard}, local_providers);
}

enum class SetOp { FindInSet };
struct SetProvider {
    decltype(&d::StringSplitFun::GetFunction) split;
    decltype(&d::ListPositionFun::GetFunction) position;
    constexpr bool valid_for(SetOp) const { return split && position; }
};
constexpr udf::LogicalUdf<SetOp> set_ops[] = {{SetOp::FindInSet, "FIND_IN_SET", 2, 2}};
constexpr udf::PhysicalUdf<SetOp, SetProvider> set_providers[] = {
    {SetOp::FindInSet, {d::StringSplitFun::GetFunction, d::ListPositionFun::GetFunction}},
};
static_assert(udf::complete(set_ops, set_providers));
const SetProvider &set_provider(d::Connection &connection, size_t arity) {
    return udf::select(set_ops[0], arity, {binding_detail::udf_dialect(connection)}, set_providers);
}

d::ExpressionType comparison_operation(const c::BinaryComparison &expression) {
    if (dynamic_cast<const c::EqualTo *>(&expression)) return d::ExpressionType::COMPARE_EQUAL;
    if (dynamic_cast<const c::EqualNullSafe *>(&expression)) return d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
    if (dynamic_cast<const c::LessThan *>(&expression)) return d::ExpressionType::COMPARE_LESSTHAN;
    if (dynamic_cast<const c::LessThanOrEqual *>(&expression)) return d::ExpressionType::COMPARE_LESSTHANOREQUALTO;
    if (dynamic_cast<const c::GreaterThan *>(&expression)) return d::ExpressionType::COMPARE_GREATERTHAN;
    if (dynamic_cast<const c::GreaterThanOrEqual *>(&expression)) return d::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
    throw std::invalid_argument("Unported native comparison description");
}
// Fixed builtin comparison kernels produce Boolean values for these native
// representations. Collation/alias/extension and UNION domains need separate proof.
bool comparison_preserves_non_null(const d::LogicalType &type) {
    return !d::TypeVisitor::Contains(type, [](const d::LogicalType &part) {
        if (part.HasAlias() || part.id() == d::LogicalTypeId::UNION ||
            (part.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(part).empty())) return true;
        switch (part.InternalType()) {
        case d::PhysicalType::BOOL: case d::PhysicalType::INT8: case d::PhysicalType::INT16:
        case d::PhysicalType::INT32: case d::PhysicalType::INT64: case d::PhysicalType::INT128:
        case d::PhysicalType::UINT8: case d::PhysicalType::UINT16: case d::PhysicalType::UINT32:
        case d::PhysicalType::UINT64: case d::PhysicalType::UINT128: case d::PhysicalType::FLOAT:
        case d::PhysicalType::DOUBLE: case d::PhysicalType::VARCHAR: case d::PhysicalType::INTERVAL:
        case d::PhysicalType::STRUCT: case d::PhysicalType::LIST: case d::PhysicalType::ARRAY: return false;
        default: return true;
        }
    });
}
bool map_key_comparisons_compatible(const d::LogicalType &key_type, bool allow_null_type = false) {
    const bool unsupported = d::TypeVisitor::Contains(key_type, [&](const d::LogicalType &type) {
        if (type.id() == d::LogicalTypeId::SQLNULL) return !allow_null_type;
        // Visit original types: VisitReplace rebuilds containers and can erase
        // their alias. UNION equality can be NULL for an active NULL member;
        // nested INTERVAL sort keys are not normalized like SQL equality.
        if (type.HasAlias() || type.id() == d::LogicalTypeId::UNION || type.id() == d::LogicalTypeId::INTERVAL)
            return true;
        // These specialized representations require a separate equality proof.
        if (type.id() == d::LogicalTypeId::BIGNUM || type.id() == d::LogicalTypeId::BIT ||
            type.id() == d::LogicalTypeId::TYPE || type.id() == d::LogicalTypeId::GEOMETRY ||
            type.id() == d::LogicalTypeId::VARIANT) return true;
        if (type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty()) return true;
        // Same physical dispatch supported by fixed ListSearchOp, which is
        // called by map_extract_value. This is a type proof, not a value kernel.
        switch (type.InternalType()) {
        case d::PhysicalType::BOOL: case d::PhysicalType::INT8: case d::PhysicalType::INT16:
        case d::PhysicalType::INT32: case d::PhysicalType::INT64: case d::PhysicalType::INT128:
        case d::PhysicalType::UINT8: case d::PhysicalType::UINT16: case d::PhysicalType::UINT32:
        case d::PhysicalType::UINT64: case d::PhysicalType::UINT128: case d::PhysicalType::FLOAT:
        case d::PhysicalType::DOUBLE: case d::PhysicalType::VARCHAR: case d::PhysicalType::INTERVAL:
        case d::PhysicalType::STRUCT: case d::PhysicalType::LIST: case d::PhysicalType::ARRAY: return false;
        default: return true;
        }
    });
    return !unsupported;
}
} // namespace
// Each compile owns its lexical frames. The frame contains only native plan
// definitions; DuckDB owns all per-row/per-element values and execution state.
struct CatalystExpressionCompiler::CompilationScope {
    CompilationScope *parent = nullptr;
    bool boolean_expression = false;
    bool boolean_context() const { return boolean_expression || (parent && parent->boolean_context()); }
    std::vector<d::LogicalType> slots;
    const std::vector<d::LogicalType> *root_types = nullptr;
    const auto &slot_types() const { return root_types ? *root_types : slots; }
    struct Parameter {
        execution::PlanningBorrow<const c::NamedLambdaVariable> variable;
        d::unique_ptr<d::Expression> expression;
    };
    std::vector<Parameter> parameters;
    struct Capture {
        c::Expression::Ptr source;
        d::idx_t slot;
    };
    std::vector<Capture> captured;
    d::vector<d::unique_ptr<d::Expression>> native_captures;
};
d::unique_ptr<d::Expression> CatalystExpressionCompiler::compile(const c::Expression::Ptr &expression) const {
    native_read_detail::ValidationTrace::CompileScope trace;
    if (!expression) throw std::invalid_argument("Catalyst native compilation requires a resolved expression");
    if (!expression->resolved()) {
        std::string message = "Catalyst native compilation requires a resolved expression";
        // Unresolved children may not expose a computational type yet.
        if (expression->children_resolved()) message += ": " + expression->check_input_data_types().message;
        throw std::invalid_argument(message);
    }
    // Check the owner frame even for a literal or an already prepared input.
    const auto width = input_.size();
    if (input_types_.size() != width) {
        std::vector<d::LogicalType> types;
        types.reserve(width);
        for (size_t i = 0; i < width; ++i) types.push_back(input_[i]->data_type());
        input_types_ = std::move(types);
    }
    CompilationScope scope;
    scope.root_types = &input_types_;
    return compile_bound(c::BindReferences::bind_reference(expression, input_), scope);
}
execution::PlanningBorrow<const c::Cast> CatalystExpressionCompiler::bind_cast(const execution::PlanningBorrow<const c::Cast> &expression) const {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("Cast binding requires a resolved child");
    // Type-only binding must never evaluate the actual child (including a
    // constant that would throw). Input slot 0 is a metadata binding probe.
    const auto source = expression->child()->data_type();
    auto native = bind_native_cast(connection_, d::make_uniq<d::BoundReferenceExpression>(source, 0),
        expression->data_type(), expression->is_try_cast());
    if (!native->GetReturnType().EqualsIncludingCollation(expression->data_type()))
        throw std::invalid_argument("Native cast binding returned a different target type");
    const auto facts = native_expression_properties(*native);
    c::NativeCastBinding binding{source, expression->data_type(), expression->mode(), facts.consistent,
        facts.volatile_expression, facts.can_throw, native->PropagatesNullValues()};
    const auto *reference = dynamic_cast<const d::BoundReferenceExpression *>(native.get());
    binding.identity = reference && reference->Index() == 0 && source.EqualsIncludingCollation(expression->data_type());
    binding.safe_numeric_widening = is_safe_numeric_widening(source, expression->data_type());
    return expression->with_native_binding(std::move(binding));
}
execution::PlanningBorrow<const c::BinaryComparison> CatalystExpressionCompiler::bind_equality(const execution::PlanningBorrow<const c::BinaryComparison> &expression) const {
    if (!expression || (!dynamic_cast<const c::EqualTo *>(expression.operator->()) && !dynamic_cast<const c::EqualNullSafe *>(expression.operator->())))
        throw std::invalid_argument("Equality binding requires an equality description");
    return bind_comparison(expression);
}
execution::PlanningBorrow<const c::BinaryComparison> CatalystExpressionCompiler::bind_comparison(const execution::PlanningBorrow<const c::BinaryComparison> &expression) const {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("Comparison binding requires resolved operands");
    comparison_operation(*expression); // Reject unported subclasses before publishing facts.
    const auto type = expression->left()->data_type();
    if (!type.EqualsIncludingCollation(expression->right()->data_type())) throw std::invalid_argument("Comparison binding requires identically typed operands");
    const bool ordering = expression->is_ordering_comparison();
    const std::vector<d::ExpressionType> operations = ordering ? std::vector<d::ExpressionType>{
        d::ExpressionType::COMPARE_LESSTHAN,d::ExpressionType::COMPARE_LESSTHANOREQUALTO,
        d::ExpressionType::COMPARE_GREATERTHAN,d::ExpressionType::COMPARE_GREATERTHANOREQUALTO} :
        std::vector<d::ExpressionType>{d::ExpressionType::COMPARE_EQUAL,d::ExpressionType::COMPARE_NOT_DISTINCT_FROM};
    c::NativeComparisonBinding binding{type,true,false,false,true,!ordering && type.IsIntegral() && !type.HasAlias(),ordering};
    binding.non_null_inputs_produce_non_null = comparison_preserves_non_null(type);
    // Share conservative type facts across each source canonicalization family.
    // Type-only slot probes never evaluate the user's children.
    for (auto operation : operations) {
        auto native = bind_native_comparison(connection_,d::make_uniq<d::BoundReferenceExpression>(type,0),
            d::make_uniq<d::BoundReferenceExpression>(type,1),operation);
        const auto facts = native_expression_properties(*native);
        // PushCollation can consult session defaults and user collations even
        // when input_type itself has no collation. Prove the actual operands
        // stayed direct references; unknown transformations remain conservative.
        const auto *function = dynamic_cast<const d::BoundFunctionExpression *>(native.get());
        bool direct = function && function->GetChildren().size() == 2;
        if (direct) for (size_t i = 0; i < 2; ++i) {
            const auto *reference = dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[i].get());
            direct = direct && reference && reference->Index() == i && reference->GetReturnType().EqualsIncludingCollation(type);
        }
        binding.non_null_inputs_produce_non_null &= direct;
        binding.consistent &= facts.consistent;
        binding.volatile_expression |= facts.volatile_expression;
        binding.can_throw |= facts.can_throw;
        if (operation != d::ExpressionType::COMPARE_NOT_DISTINCT_FROM) binding.null_intolerant &= native->PropagatesNullValues();
    }
    // Equality substitution additionally needs value-identity proof; nocase
    // strings and signed floating zero remain excluded as before.
    return expression->with_native_binding(std::move(binding));
}
execution::PlanningBorrow<const c::SortOrder> CatalystExpressionCompiler::bind_order(const execution::PlanningBorrow<const c::SortOrder> &order) const {
    if (!order || !order->children_resolved()) throw std::invalid_argument("Native order binding requires resolved key descriptions");
    const auto type=order->data_type();
    auto native=prepare_native_order_key(connection_,d::make_uniq<d::BoundReferenceExpression>(type,0));
    return order->with_native_binding({type,native->GetReturnType()});
}
execution::PlanningBorrow<const c::InSubquery> CatalystExpressionCompiler::bind_in_subquery(const execution::PlanningBorrow<const c::InSubquery> &expression) const {
    auto access = execution::CurrentAccess::get();
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("InSubquery binding requires resolved children");
    const auto check = expression->check_input_data_types();
    if (check.message != "NATIVE_IN_SUBQUERY_NOT_BOUND" && check.is_failure()) throw std::invalid_argument(check.message);
    c::NativeInSubqueryBinding binding;
    for (const auto &value : expression->values()) binding.value_types.push_back(value->data_type());
    for (const auto &value : expression->query()->child_outputs()) binding.query_types.push_back(value->data_type());
    auto value = expression->value();
    if (const auto row = access.cast<const c::CreateNamedStruct>(value); expression->values().size() > 1 && row) {
        const auto prepared = bind_named_struct(row); binding.row = prepared->native_binding(); value = prepared;
    }
    const auto order = bind_order(c::NodeFactory<c::SortOrder>::make(access, value, c::SortDirection::ascending()));
    binding.ordering = *order->native_binding();
    return expression->with_native_binding(std::move(binding));
}
execution::PlanningBorrow<const c::In> CatalystExpressionCompiler::bind_in(const execution::PlanningBorrow<const c::In> &expression) const {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("In binding requires resolved operands");
    const auto type = expression->value()->data_type();
    d::vector<d::unique_ptr<d::Expression>> probes;
    for (const auto &child : expression->children()) {
        if (!type.EqualsIncludingCollation(child->data_type())) throw std::invalid_argument("In binding requires identically typed operands");
        probes.push_back(d::make_uniq<d::BoundReferenceExpression>(type, probes.size()));
    }
    auto native = bind_native_in(connection_, std::move(probes));
    const auto facts = native_expression_properties(*native);
    return expression->with_native_binding({type, expression->list().size(),
        facts.consistent, facts.volatile_expression, facts.can_throw});
}
execution::PlanningBorrow<const c::InSet> CatalystExpressionCompiler::bind_in_set(const execution::PlanningBorrow<const c::InSet> &expression) const {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("InSet binding requires a resolved child");
    const auto type = expression->child()->data_type();
    d::vector<d::unique_ptr<d::Expression>> probes;
    probes.push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
    for (const auto &value : expression->hset()) {
        if (!type.EqualsIncludingCollation(value.type())) throw std::invalid_argument("InSet binding requires identically typed operands");
        // Native comparison preparation distinguishes literal constants from
        // references. Keep the real static candidates; only the user's child
        // is a non-evaluated slot probe.
        probes.push_back(d::make_uniq<d::BoundConstantExpression>(value));
    }
    auto native = bind_native_in(connection_, std::move(probes));
    const auto facts = native_expression_properties(*native);
    return expression->with_native_binding({type, expression->hset().size(),
        facts.consistent, facts.volatile_expression, facts.can_throw});
}
execution::PlanningBorrow<const c::SpecifiedWindowFrame> CatalystExpressionCompiler::bind_window_frame(
    const execution::PlanningBorrow<const c::SpecifiedWindowFrame> &frame) const {
    auto access = execution::CurrentAccess::get();
    if (!frame) throw std::invalid_argument("null native window frame");
    const auto check = frame->check_input_data_types();
    // Structural/type failures take precedence. Never execute an expression
    // merely to check a frame that has already failed an earlier source rule.
    if (check.message != "NATIVE_WINDOW_FRAME_COMPARISON_NOT_BOUND") return frame;
    auto comparison = bind_comparison(c::NodeFactory<c::GreaterThan>::make(access, frame->lower(), frame->upper()));
    const auto value = evaluate_constant(comparison);
    if (value.type() != d::LogicalType::BOOLEAN) throw std::logic_error("native frame comparison is not BOOLEAN");
    return frame->with_native_comparison({frame->lower(), frame->upper(), !value.IsNull() && value.GetValue<bool>()});
}
execution::PlanningBorrow<const c::WindowSpecDefinition> CatalystExpressionCompiler::bind_window_spec(
    const execution::PlanningBorrow<const c::WindowSpecDefinition> &spec) const {
    auto access = execution::CurrentAccess::get();
    if (!spec) throw std::invalid_argument("null native window specification");
    auto frame = spec->frame_specification();
    if (auto specified = access.cast<const c::SpecifiedWindowFrame>(frame)) frame = bind_window_frame(specified);
    c::SortOrder::Ordering orders;
    for (const auto &order : spec->order_spec()) orders.push_back(order->child()->resolved() ? bind_order(order) : order);
    auto result = c::CurrentOrigin::with_origin(spec->origin(), [&] {
        return c::NodeFactory<c::WindowSpecDefinition>::make(access, c::Expression::Children(spec->partition_spec().begin(), spec->partition_spec().end()), std::move(orders), std::move(frame), spec->native_binding());
    });
    result->copy_tags_from(*spec);
    if (result->check_input_data_types().message != "NATIVE_RANGE_FRAME_NOT_BOUND") return result;
    const auto specified = access.cast<const c::SpecifiedWindowFrame>(result->frame_specification());
    if (!specified->children_resolved() || !result->order_spec()[0]->child()->resolved()) return result;
    const auto order_type = result->order_spec()[0]->data_type();
    const auto boundaries = specified->value_boundary();
    const auto offset_type = boundaries[0]->data_type();
    bool accepted = true;
    for (const auto &boundary : boundaries) {
        if (!accepted) break;
        for (const auto &operation : {std::string("+"), std::string("-")}) {
            d::vector<d::unique_ptr<d::Expression>> arguments;
            arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(order_type, 0));
            arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(boundary->data_type(), 1));
            try { bind_native_scalar(connection_, "main", operation, std::move(arguments), true); }
            catch (const std::exception &error) {
                // RunFunctionInTransaction preserves native ErrorData, but may
                // rethrow it without the original C++ exception subclass.
                const d::ErrorData native_error(error);
                const auto subtype = native_error.ExtraInfo().find("error_subtype");
                if (native_error.Type() != d::ExceptionType::BINDER || subtype == native_error.ExtraInfo().end() ||
                    subtype->second != "NO_MATCHING_FUNCTION") throw;
                accepted = false; break;
            }
        }
    }
    c::NativeRangeFrameBinding binding{order_type, offset_type, accepted};
    if (boundaries.size() == 2) binding.second_offset_type = boundaries[1]->data_type();
    return result->with_native_binding(std::move(binding));
}
std::optional<c::AnnotatedType> CatalystExpressionCompiler::find_subquery_comparison_type(
    const c::AnnotatedType &left, const c::AnnotatedType &right) const {
    const auto target = find_native_subquery_comparison_type(connection_, left.native_type, right.native_type);
    if (!target) return {};
    return c::AnnotatedType(*target, c::merge_common_type_annotations(*target, {left, right}));
}
std::optional<c::AnnotatedType> CatalystExpressionCompiler::find_unpivot_type(const std::vector<c::AnnotatedType> &inputs) const {
    std::vector<d::LogicalType> types; for (const auto &input : inputs) types.push_back(input.native_type);
    const auto target = find_native_unpivot_type(connection_, types);
    if (!target) return {};
    return c::AnnotatedType(*target, c::merge_common_type_annotations(*target, inputs));
}
std::optional<c::AnnotatedType> CatalystExpressionCompiler::find_set_operation_type(const std::vector<c::AnnotatedType> &inputs,
    bool can_contain_nulls) const {
    std::vector<d::LogicalType> types;
    for (const auto &input : inputs) types.push_back(input.native_type);
    const auto target = find_native_set_operation_type(connection_, types, can_contain_nulls);
    return c::AnnotatedType(target, c::merge_common_type_annotations(target, inputs));
}
c::TypeCheckResult CatalystExpressionCompiler::check_grouping_type(const d::LogicalType &type) const {
    if (native_grouping_type_supported(connection_, type)) return {};
    return {c::TypeCheckResult::Kind::DataTypeMismatch, "native grouping key type is unsupported", {}};
}
d::BoundOrderByNode CatalystExpressionCompiler::compile_order(const c::SortOrder &order) const {
    if (!order.resolved()) throw std::invalid_argument("Native order compilation requires resolved key descriptions with capability binding");
    auto key=prepare_native_order_key(connection_,compile(order.child()));
    if (!key->GetReturnType().EqualsIncludingCollation(order.native_binding()->prepared_type))
        throw std::invalid_argument("Native order preparation differs from bound type facts");
    return d::BoundOrderByNode(order.is_ascending() ? d::OrderType::ASCENDING : d::OrderType::DESCENDING,
        order.null_ordering().is_nulls_first() ? d::OrderByNullType::NULLS_FIRST : d::OrderByNullType::NULLS_LAST,std::move(key));
}
execution::PlanningBorrow<const c::UpdateFields> CatalystExpressionCompiler::bind_update_fields(const execution::PlanningBorrow<const c::UpdateFields> &expression) const {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("native UpdateFields binding requires resolved children");
    const auto check = expression->check_input_data_types();
    if (check.is_success()) return expression;
    if (check.message != "NATIVE_UPDATE_FIELDS_NOT_BOUND") throw std::invalid_argument(check.message);
    c::NativeUpdateFieldsBinding binding;
    d::vector<d::unique_ptr<d::Expression>> values;
    for (const auto &field : expression->new_fields()) {
        binding.names.push_back(field.name);
        binding.types.push_back(field.data_type);
        values.push_back(d::make_uniq<d::BoundReferenceExpression>(field.data_type, 0));
    }
    auto constructor = bind_native_struct(connection_, binding.names, std::move(values));
    binding.result_type = constructor->GetReturnType();
    return expression->with_native_binding(std::move(binding));
}
execution::PlanningBorrow<const c::Stack> CatalystExpressionCompiler::bind_stack(const execution::PlanningBorrow<const c::Stack> &expression) const {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("native Stack binding requires resolved children");
    const auto check = expression->check_input_data_types();
    if (check.is_success() || check.message != "NATIVE_STACK_NUM_ROWS_NOT_BOUND") return expression;
    const auto value = evaluate_constant(expression->children()[0]);
    if (value.type() != d::LogicalType::INTEGER) throw std::logic_error("native Stack numRows type changed");
    return expression->with_native_binding({expression->children()[0], value.IsNull() ? 0 : value.GetValue<int32_t>()});
}
execution::PlanningBorrow<const c::CreateNamedStruct> CatalystExpressionCompiler::bind_named_struct(const execution::PlanningBorrow<const c::CreateNamedStruct> &expression) const {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("native struct binding requires resolved children");
    const auto check = expression->check_input_data_types();
    if (check.is_success() || check.message != "NATIVE_NAMED_STRUCT_NOT_BOUND") return expression;
    const auto original = expression->native_binding();
    if (original && original->result_annotations)
        throw std::invalid_argument("native struct rebinding cannot discard its explicit output schema");
    c::NativeNamedStructBinding binding;
    binding.name_expressions = expression->name_exprs();
    std::vector<std::string> names;
    bool has_null = false;
    for (const auto &name : binding.name_expressions) {
        const auto value = evaluate_constant(name);
        if (value.IsNull()) { binding.names.push_back({}); has_null = true; }
        else { auto text = value.GetValue<std::string>(); binding.names.push_back(text); names.push_back(std::move(text)); }
    }
    d::vector<d::unique_ptr<d::Expression>> arguments;
    for (const auto &value : expression->val_exprs()) {
        const auto type = value->data_type(); binding.value_types.push_back(type);
        arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
    }
    if (!has_null) binding.result_type = bind_native_struct(connection_, names, std::move(arguments))->GetReturnType();
    auto result = expression->with_native_binding(std::move(binding));
    result->check_input_data_types(); return result;
}
bool CatalystExpressionCompiler::map_lookup_rewrite_keys_safe(const c::CreateMap &map, const c::Expression::Ptr &key) const {
    auto access = execution::CurrentAccess::get();
    const auto check = map.check_input_data_types();
    if (check.is_failure()) throw std::invalid_argument(check.message);
    if (!key || !key->resolved()) throw std::invalid_argument("map rewrite requires resolved lookup key");
    const auto key_type = d::MapType::KeyType(map.data_type());
    if (!key_type.EqualsIncludingCollation(key->data_type())) throw std::invalid_argument("map lookup key type differs");
    if (!map_key_comparisons_compatible(key_type)) return false;
    auto equality = bind_native_comparison(connection_, d::make_uniq<d::BoundReferenceExpression>(key_type, 0),
        d::make_uniq<d::BoundReferenceExpression>(key_type, 1), d::ExpressionType::COMPARE_EQUAL);
    const auto *comparison = dynamic_cast<const d::BoundFunctionExpression *>(equality.get());
    if (!comparison || !d::BoundComparisonExpression::IsComparison(*comparison) ||
        d::BoundComparisonExpression::Left(*comparison).GetExpressionClass() != d::ExpressionClass::BOUND_REF ||
        d::BoundComparisonExpression::Right(*comparison).GetExpressionClass() != d::ExpressionClass::BOUND_REF) return false;
    c::Expression::Children validation;
    for (const auto &part : map.keys()) {
        if (!part->foldable() || !part->deterministic() || part->throwable()) return false;
        validation.push_back(part);
        validation.push_back(c::NodeFactory<c::Literal>::make(access, d::Value::INTEGER(0)));
    }
    auto result = evaluate_for_folding(c::NodeFactory<c::CreateMap>::make(access, std::move(validation), map.use_string_type_when_empty()));
    return result.value() != nullptr; // NULL/duplicate keys retain original runtime validation.
}
c::ConstantEvaluation CatalystExpressionCompiler::evaluate_for_folding(const c::Expression::Ptr &expression) const {
    // Compile/rebind outside the recoverable-evaluation boundary. An invalid
    // plan, missing function or changed environment must never become a tag.
    auto native = compile(expression);
    const auto facts = native_expression_properties(*native);
    if (!facts.foldable || !facts.consistent || facts.volatile_expression)
        return c::ConstantEvaluation::not_foldable();
    try {
        return c::ConstantEvaluation::evaluated(evaluate_native_constant(connection_, *native));
    } catch (const d::Exception &error) {
        // Use the fixed engine's execution-error classification, not message
        // matching or a C++ approximation of SQL failure domains.
        if (!d::Exception::IsExecutionError(d::ErrorData(error).Type())) throw;
        return c::ConstantEvaluation::failed(std::current_exception());
    }
}
d::Value CatalystExpressionCompiler::evaluate_constant(const c::Expression::Ptr &expression) const {
    auto native = compile(expression);
    return evaluate_native_constant(connection_, *native);
}
d::unique_ptr<d::Expression> CatalystExpressionCompiler::compile_bound(const c::Expression::Ptr &expression, CompilationScope &scope) const {
    native_read_detail::ValidationTrace::bound_visit();
    auto access = execution::CurrentAccess::get();
    struct RestoreBooleanContext {
        bool &slot;
        bool previous;
        ~RestoreBooleanContext() { slot=previous; }
    } restore_boolean{scope.boolean_expression,scope.boolean_expression};
    // Native expression rewrites (including MoveConstants and IN lowering)
    // apply in value positions too. Keep checked operands opaque throughout
    // a Boolean subtree without changing numeric Project optimization.
    scope.boolean_expression = scope.boolean_expression || expression->data_type()==d::LogicalType::BOOLEAN;
    // Keep this recursive entry small. Only the matched expression family
    // needs space for its native binding temporaries.
    auto compiled = compile_scalar_and_string(expression, scope);
    if (!compiled) compiled = compile_lambda_and_higher_order(expression, scope);
    if (!compiled) compiled = compile_scalar_adapters(expression, scope);
    if (!compiled) compiled = compile_binary_arithmetic(expression, scope);
    if (!compiled) compiled = compile_arithmetic_and_predicates(expression, scope);
    if (!compiled) compiled = compile_collection_and_conditional(expression, scope);
    auto result = std::move(*compiled);
    if (!result) {
        // Only a root column or an outer lambda variable can reach this path.
        // Capture it once in the immediate parent, chaining through any nested
        // frames. Identity uses complete ExprId, never variable display names.
        d::idx_t slot = scope.slot_types().size();
        bool found = false;
        for (const auto &capture : scope.captured) {
            bool same = false;
            if (auto reference = access.cast<const c::BoundReference>(expression)) {
                auto other = access.cast<const c::BoundReference>(capture.source);
                same = other && other->ordinal() == reference->ordinal();
            } else if (auto variable = access.cast<const c::NamedLambdaVariable>(expression)) {
                auto other = access.cast<const c::NamedLambdaVariable>(capture.source);
                same = other && other->expr_id() == variable->expr_id();
            }
            if (same) {
                if (!expression->data_type().EqualsIncludingCollation(capture.source->data_type()))
                    throw std::invalid_argument("lambda capture type differs from lexical definition");
                slot = capture.slot; found = true; break;
            }
        }
        if (!found) {
            if (!scope.parent) throw std::invalid_argument("lambda capture has no parent scope");
            auto native = compile_bound(expression, *scope.parent);
            scope.slots.push_back(native->GetReturnType());
            scope.captured.push_back({expression, slot});
            scope.native_captures.push_back(std::move(native));
        }
        result = d::make_uniq<d::BoundReferenceExpression>(expression->data_type(), slot);
    }
    if (!expression->data_type().EqualsIncludingCollation(result->GetReturnType())) throw std::invalid_argument("Catalyst expression type differs from native result");
    return result;
}
CatalystExpressionCompiler::CompileMatch CatalystExpressionCompiler::compile_scalar_and_string(
        const c::Expression::Ptr &expression, CompilationScope &scope) const {
    auto access = execution::CurrentAccess::get();
    const auto compile_child = [&](const c::Expression::Ptr &child) { return compile_bound(child, scope); };
    d::unique_ptr<d::Expression> result;
    // Restore the qualified slots before compiling children. Rebinding on
    // real constants could prune a throwing child or replace native bind data.
    const auto fill_text_template = [&](const c::NativeScalarFunction &definition) {
        auto bound = restore_native_scalar_function(connection_, definition);
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &child : expression->children()) arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(bound,
            [&](const auto &reference, auto &node) {
                const auto index = reference.Index();
                if (index >= arguments.size() ||
                        !reference.GetReturnType().EqualsIncludingCollation(arguments[index]->GetReturnType()))
                    throw std::invalid_argument("mapped text function slot/type mismatch");
                node = arguments[index]->Copy();
            });
        return bound;
    };
    // Resolve inputs and output names before dispatching to function families.
    // A matched outer reference leaves result empty for compile_bound to capture.
    if (auto literal = access.cast<const c::Literal>(expression)) {
        result = d::make_uniq<d::BoundConstantExpression>(literal->value());
    } else if (auto reference = access.cast<const c::BoundReference>(expression)) {
        if (reference->ordinal() < 0 || static_cast<size_t>(reference->ordinal()) >= input_.size()) throw std::invalid_argument("Catalyst bound reference outside input layout");
        const auto &attribute = input_[static_cast<size_t>(reference->ordinal())];
        if (!reference->data_type().EqualsIncludingCollation(attribute->data_type())) throw std::invalid_argument("Catalyst bound reference type differs from input layout");
        if (!scope.parent) {
            result = d::make_uniq<d::BoundReferenceExpression>(reference->data_type(), static_cast<d::storage_t>(reference->ordinal()));
        }
    } else if (auto variable = access.cast<const c::NamedLambdaVariable>(expression)) {
        for (size_t i = 0; i < scope.parameters.size(); ++i) {
            const auto &parameter = scope.parameters[i];
            if (parameter.variable->expr_id() != variable->expr_id()) continue;
            if (!parameter.variable->data_type().EqualsIncludingCollation(variable->data_type()) ||
                !parameter.expression || !parameter.expression->GetReturnType().EqualsIncludingCollation(variable->data_type()))
                throw std::invalid_argument("lambda variable type differs from lexical parameter");
            result = parameter.expression->Copy();
            break;
        }
        if (!result && !scope.parent) throw std::invalid_argument("lambda variable outside lexical scope");
    } else if (auto alias = access.cast<const c::Alias>(expression)) {
        result = compile_child(alias->child());
        result->SetAlias(d::Identifier(alias->name()));
    } else if (auto pruning = access.cast<const c::DynamicPruningExpression>(expression)) {
        // Source eval/genCode delegates directly to the child. Preserve the
        // existing native expression and scope; no extra computation layer.
        result = compile_child(pruning->child());
    } else if (auto normalized = access.cast<const c::NormalizeNaNAndZero>(expression)) {
        result = restore_native_normalize_nan_and_zero(connection_, *normalized);
        auto child = compile_child(normalized->child());
        size_t external_slots = 0;
        // Ordinary traversal excludes lambda-local references. Only the
        // singleton-list input owns an external child occurrence.
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() != 0 ||
                !reference.GetReturnType().EqualsIncludingCollation(child->GetReturnType()))
                throw std::logic_error("NormalizeNaNAndZero native operand layout changed");
            ++external_slots;
            node = child->Copy();
        });
        if (external_slots != 1) throw std::logic_error("NormalizeNaNAndZero requires exactly one external child slot");
    } else if (auto tag = access.cast<const c::TaggingExpression>(expression)) {
        // constraintExpressions.scala:24-30 delegates evaluation/codegen to
        // the child. This marker neither computes nor certifies normalization.
        result = compile_child(tag->child());
    } else if (auto least = access.cast<const c::Least>(expression)) {
        result = restore_native_least(connection_, *least);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &child : least->children()) arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() >= arguments.size() || !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
                throw std::logic_error("Least native operand layout changed");
            node = arguments[reference.Index()]->Copy();
        });
    } else if (auto greatest = access.cast<const c::Greatest>(expression)) {
        result = restore_native_greatest(connection_, *greatest);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &child : greatest->children()) arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() >= arguments.size() || !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
                throw std::logic_error("Greatest native operand layout changed");
            node = arguments[reference.Index()]->Copy();
        });
    } else if (auto concat = access.cast<const c::Concat>(expression)) {
        result = restore_native_concat(connection_,*concat);
        d::vector<d::unique_ptr<d::Expression>> arguments;for(const auto &child:concat->children())arguments.push_back(compile_child(child));
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()>=arguments.size()||!reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))throw std::logic_error("Native Concat argument layout differs");
            node=arguments[reference.Index()]->Copy();
        });
    } else if (auto math = access.cast<const c::LeafMathExpression>(expression)) {
        result = restore_native_leaf_math(connection_, *math);
    } else if (auto string_unary = access.cast<const c::Length>(expression)) {
        result=restore_native_string_unary(connection_,*string_unary);const auto argument=compile_child(string_unary->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native string unary argument layout differs");
            node=argument->Copy();
        });
    } else if (auto string_unary = access.cast<const c::BitLength>(expression)) {
        result=restore_native_string_unary(connection_,*string_unary);const auto argument=compile_child(string_unary->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native string unary argument layout differs");
            node=argument->Copy();
        });
    } else if (auto string_unary = access.cast<const c::OctetLength>(expression)) {
        result=restore_native_string_unary(connection_,*string_unary);const auto argument=compile_child(string_unary->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native string unary argument layout differs");
            node=argument->Copy();
        });
    } else if (auto string_unary = access.cast<const c::Ascii>(expression)) {
        result=restore_native_string_unary(connection_,*string_unary);const auto argument=compile_child(string_unary->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native string unary argument layout differs");
            node=argument->Copy();
        });
    } else if (auto string_unary = access.cast<const c::Chr>(expression)) {
        result=restore_native_string_unary(connection_,*string_unary);const auto argument=compile_child(string_unary->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native string unary argument layout differs");
            node=argument->Copy();
        });
    } else if (const auto math = access.cast<const c::BinaryMathExpression>(expression); math &&
            (math->kind() == c::BinaryMathKind::Pow || (math->kind() == c::BinaryMathKind::Logarithm && !math->natural_log()))) {
        std::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(math->left()));
        arguments.push_back(compile_child(math->right()));
        result = compile_native_binary_math(connection_, *math, std::move(arguments));
    } else if (access.cast<const c::Like>(expression) || access.cast<const c::StringPredicate>(expression) ||
            access.cast<const c::MapFromArrays>(expression) || access.cast<const c::BinaryMathExpression>(expression)) {
        // Spark BinaryExpression evaluates right only for non-NULL left rows.
        // Native scalar functions otherwise evaluate both children for a mixed
        // batch, so put the real operands in nested native invocation scopes.
        if (const auto like = access.cast<const c::Like>(expression))
            result = restore_native_like(connection_, *like);
        else if (const auto predicate = access.cast<const c::StringPredicate>(expression))
            result = restore_native_string_predicate(connection_, *predicate);
        else if (const auto math = access.cast<const c::BinaryMathExpression>(expression))
            result = restore_native_binary_math(connection_, *math);
        else {
            const auto arrays = access.cast<const c::MapFromArrays>(expression);
            if (!arrays->binding_matches_input()) throw std::invalid_argument("MapFromArrays input requires rebinding");
            result = restore_native_map_function(connection_, *arrays->definition());
        }
        const auto result_type = expression->data_type();
        const auto children = expression->children();
        if (children.size() != 2 || !result->GetReturnType().EqualsIncludingCollation(result_type))
            throw std::logic_error("native NULL-intolerant binary layout changed");
        const auto left_type = children[0]->data_type();
        const auto right_type = children[1]->data_type();
        auto left = compile_child(children[0]);
        CompilationScope left_scope;
        left_scope.parent = &scope;
        left_scope.slots = {left_type};
        auto right = compile_bound(children[1], left_scope);
        // The inner invocation receives [right, already-evaluated left].
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            const auto index = reference.Index();
            if (index > 1 || !reference.GetReturnType().EqualsIncludingCollation(index == 0 ? left_type : right_type))
                throw std::logic_error("native NULL-intolerant binary argument layout differs");
            node = d::make_uniq<d::BoundReferenceExpression>(reference.GetReturnType(), index == 0 ? 1 : 0);
        });
        const auto guard = [&](const d::LogicalType &input_type, d::unique_ptr<d::Expression> body) {
            auto is_null = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
            is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(input_type, 0));
            return d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
                d::make_uniq<d::BoundConstantExpression>(d::Value(result_type)), std::move(body));
        };
        d::vector<d::unique_ptr<d::Expression>> captures;
        captures.push_back(d::make_uniq<d::BoundReferenceExpression>(left_type, 0));
        auto operation = bind_native_lambda_invoke(connection_, std::move(right),
            guard(right_type, std::move(result)), std::move(captures));
        result = bind_native_lambda_invoke(connection_, std::move(left),
            guard(left_type, std::move(operation)), std::move(left_scope.native_captures));
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow())
            result = d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto like = access.cast<const c::MultiLikeBase>(expression)) {
        if (!like->binding_matches_input())
            throw std::invalid_argument("Unsupported Catalyst expression in native compiler: MultiLike requires native binding");
        result = restore_native_multi_like(connection_, *like);
        const auto argument = compile_child(like->child());
        size_t external_references = 0;
        // DuckDB deliberately keeps lambda-local references outside this
        // iterator. Only the list_value input is replaced, exactly once.
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::logic_error("Native MultiLike argument layout differs");
            ++external_references;
            node = argument->Copy();
        });
        if (external_references != 1) throw std::logic_error("Native MultiLike requires exactly one input evaluation");
    } else if (auto sort = access.cast<const c::MapSort>(expression)) {
        if (!sort->binding_matches_input()) throw std::invalid_argument("MapSort input requires rebinding");
        result = restore_native_map_function(connection_, *sort->definition());
        const auto argument = compile_child(sort->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::invalid_argument("native MapSort argument layout differs");
            node = argument->Copy();
        });
    } else if (auto key = access.cast<const c::CollationKey>(expression)) {
        result=restore_native_collation_key(connection_,*key);
        auto argument=compile_child(key->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::invalid_argument("Native collation key argument layout differs");
            node=argument->Copy();
        });
    } else if (auto conversion = access.cast<const c::CaseConversionExpression>(expression)) {
        result = restore_native_case_conversion(connection_,*conversion);
        const auto argument = compile_child(conversion->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node){
            if(reference.Index()!=0||!reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))throw std::logic_error("Native case conversion argument layout differs");
            node=argument->Copy();
        });
    } else if (auto tagged = access.cast<const c::KnownNotNull>(expression)) {
        result = compile_child(tagged->child());
    } else if (auto format = access.cast<const c::FormatExpression>(expression)) {
        result = restore_native_format_expression(connection_, *format);
        const auto input = compile_child(format->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,
            [&](d::BoundReferenceExpression &reference, d::unique_ptr<d::Expression> &node) {
                if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(input->GetReturnType()))
                    throw std::invalid_argument("native format input slot/type mismatch");
                node = input->Copy();
            });
    } else if (auto unscaled = access.cast<const c::UnscaledValue>(expression)) {
        result = restore_native_unscaled_value(connection_, *unscaled);
        const auto input = compile_child(unscaled->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,
            [&](d::BoundReferenceExpression &reference, d::unique_ptr<d::Expression> &node) {
                if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(input->GetReturnType()))
                    throw std::invalid_argument("native UnscaledValue input slot/type mismatch");
                node = input->Copy();
            });
    } else if (auto decimal = access.cast<const c::MakeDecimal>(expression)) {
        result = restore_native_make_decimal(connection_, *decimal);
        const auto input = compile_child(decimal->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,
            [&](d::BoundReferenceExpression &reference, d::unique_ptr<d::Expression> &node) {
                if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(input->GetReturnType()))
                    throw std::invalid_argument("native MakeDecimal input slot/type mismatch");
                node = input->Copy();
            });
    } else if (auto transform = access.cast<const c::TransformExpression>(expression)) {
        result = compile_child(transform->resolved_function());
    } else if (auto repeat = access.cast<const c::StringRepeat>(expression)) {
        if(!repeat->binding_matches_input() || !is_native_repeat_function(*repeat->function()))
            throw std::invalid_argument("StringRepeat requires its qualified native definition");
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &child:repeat->children())arguments.push_back(compile_child(child));
        result=compile_native_repeat_function(connection_,*repeat->function(),std::move(arguments));
    } else if (auto instr = access.cast<const c::StringInstr>(expression)) {
        if(!instr->binding_matches_input() || !is_native_instr_function(*instr->function()))
            throw std::invalid_argument("StringInstr requires its qualified native definition");
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &child:instr->children())arguments.push_back(compile_child(child));
        result=compile_native_instr_function(connection_,*instr->function(),std::move(arguments));
    } else if (auto replace = access.cast<const c::StringReplace>(expression)) {
        if(!replace->binding_matches_input() || !is_native_replace_function(*replace->function()))
            throw std::invalid_argument("StringReplace requires its qualified native definition");
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &child:replace->children())arguments.push_back(compile_child(child));
        result=compile_native_replace_function(connection_,*replace->function(),std::move(arguments));
    } else if (auto trim = access.cast<const c::StringTrim>(expression)) {
        if(!trim->binding_matches_input() || !is_native_trim_function(*trim->function()))
            throw std::invalid_argument("StringTrim requires its qualified native definition");
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &child:trim->children())arguments.push_back(compile_child(child));
        result=compile_native_trim_function(connection_,*trim->function(),std::move(arguments));
    } else if (auto ltrim = access.cast<const c::StringTrimLeft>(expression)) {
        if(!ltrim->binding_matches_input() || !is_native_ltrim_function(*ltrim->function()))
            throw std::invalid_argument("StringTrimLeft requires its qualified native definition");
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &child:ltrim->children())arguments.push_back(compile_child(child));
        result=compile_native_ltrim_function(connection_,*ltrim->function(),std::move(arguments));
    } else if (auto rtrim = access.cast<const c::StringTrimRight>(expression)) {
        if(!rtrim->binding_matches_input() || !is_native_rtrim_function(*rtrim->function()))
            throw std::invalid_argument("StringTrimRight requires its qualified native definition");
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &child:rtrim->children())arguments.push_back(compile_child(child));
        result=compile_native_rtrim_function(connection_,*rtrim->function(),std::move(arguments));
    } else if (auto lpad = access.cast<const c::StringLPad>(expression)) {
        if(!lpad->binding_matches_input() || !is_native_lpad_function(*lpad->function()))
            throw std::invalid_argument("StringLPad requires its qualified native definition");
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &child:lpad->children())arguments.push_back(compile_child(child));
        result=compile_native_lpad_function(connection_,*lpad->function(),std::move(arguments));
    } else if (auto rpad = access.cast<const c::StringRPad>(expression)) {
        if(!rpad->binding_matches_input() || !is_native_rpad_function(*rpad->function()))
            throw std::invalid_argument("StringRPad requires its qualified native definition");
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &child:rpad->children())arguments.push_back(compile_child(child));
        result=compile_native_rpad_function(connection_,*rpad->function(),std::move(arguments));
    } else if (auto left = access.cast<const c::Left>(expression)) {
        if(!left->binding_matches_input() || !is_native_left_function(*left->function()))
            throw std::invalid_argument("Left requires its qualified native definition");
        result=compile_child(left->replacement());
    } else if (auto extract = access.cast<const c::Extract>(expression)) {
        result=compile_child(extract->replacement());
    } else if (auto concat = access.cast<const c::ConcatWs>(expression)) {
        if(!concat->binding_matches_input() || !is_native_concat_ws_function(*concat->function()))
            throw std::invalid_argument("ConcatWs requires its qualified native definition");
        result = fill_text_template(*concat->function());
    } else if (auto right = access.cast<const c::Right>(expression)) {
        if(!right->binding_matches_input() || !is_native_right_function(*right->function()))
            throw std::invalid_argument("Right requires its qualified native definition");
        result=compile_child(right->replacement());
    } else if (auto substring = access.cast<const c::Substring>(expression)) {
        if(!substring->binding_matches_input() || !is_native_substring_function(*substring->function()))
            throw std::invalid_argument("Substring requires its qualified native definition");
        result = fill_text_template(*substring->function());
    } else if (auto apply = access.cast<const c::ApplyFunctionExpression>(expression)) {
        if (!apply->resolved()) throw std::invalid_argument("Native scalar arguments require rebinding");
        if(is_native_trunc_function(*apply->function()))qualify_native_trunc_application(connection_,*apply);
        result = restore_native_scalar_function(connection_,*apply->function());
        std::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &child : apply->children()) arguments.push_back(compile_child(child));
        if(is_native_trunc_function(*apply->function()))result=compile_native_trunc_function(connection_,*apply->function(),std::move(arguments));
        else if(is_native_round_function(*apply->function()))result=compile_native_round_function(connection_,*apply->function(),std::move(arguments));
        else if(is_native_left_function(*apply->function()))result=compile_native_left_function(connection_,*apply->function(),std::move(arguments));
        else if(is_native_right_function(*apply->function()))result=compile_native_right_function(connection_,*apply->function(),std::move(arguments));
        else {
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,
            [&](d::BoundReferenceExpression &reference,d::unique_ptr<d::Expression> &node) {
                if (reference.Index() >= arguments.size() ||
                    !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
                    throw std::invalid_argument("Native scalar function slot/type mismatch");
                node = arguments[reference.Index()]->Copy();
            });
        }
    } else {
        return std::nullopt;
    }
    return CompileMatch(std::move(result));
}

CatalystExpressionCompiler::CompileMatch CatalystExpressionCompiler::compile_lambda_and_higher_order(
        const c::Expression::Ptr &expression, CompilationScope &scope) const {
    auto access = execution::CurrentAccess::get();
    const auto compile_child = [&](const c::Expression::Ptr &child) { return compile_bound(child, scope); };
    d::unique_ptr<d::Expression> result;
    if (auto transform = access.cast<const c::ArrayTransform>(expression)) {
        if (!transform->check_argument_data_types().is_success())
            throw std::invalid_argument("ArrayTransform native compilation requires valid argument types");
        auto argument = compile_child(transform->argument());
        auto element = transform->element_variable();
        auto index = transform->index_variable();
        CompilationScope local;
        local.parent = &scope;
        if (index) {
            if (index->expr_id() == element->expr_id()) throw std::invalid_argument("duplicate lambda parameter identity");
            local.slots.push_back(d::LogicalType::BIGINT);
        }
        const auto type = argument->GetReturnType();
        const auto element_type = type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(type) : d::ArrayType::GetChildType(type);
        if (!element->data_type().EqualsIncludingCollation(element_type) || (index && index->data_type() != d::LogicalType::INTEGER))
            throw std::invalid_argument("lambda parameter type differs from native input layout");
        local.slots.push_back(element_type);
        local.parameters.push_back({element,d::make_uniq<d::BoundReferenceExpression>(element_type,index?1:0)});
        if (index) local.parameters.push_back({index, bind_native_lambda_index(connection_).expression});
        const auto physical_parameter_count=local.slots.size();
        auto body = compile_bound(transform->function_for_eval(), local);
        result = bind_native_list_transform(connection_, std::move(argument), std::move(body), physical_parameter_count, std::move(local.native_captures));
    } else if (auto filter = access.cast<const c::ArrayFilter>(expression)) {
        if (!filter->check_argument_data_types().is_success() ||
            filter->argument()->data_type().id() != d::LogicalTypeId::LIST)
            throw std::invalid_argument("ArrayFilter native compilation requires variable-length LIST input");
        const auto lambda = access.cast<const c::LambdaFunction>(filter->function());
        if (!lambda || lambda->arguments().empty() || lambda->arguments().size() > 2 ||
            !lambda->data_type().EqualsIncludingCollation(d::LogicalType::BOOLEAN))
            throw std::invalid_argument("ArrayFilter requires a BOOLEAN lambda with one or two parameters");
        const auto parameters = lambda->arguments();
        const auto element = access.cast<const c::NamedLambdaVariable>(parameters[0]);
        const auto index = parameters.size() == 2 ? access.cast<const c::NamedLambdaVariable>(parameters[1]) :
            execution::PlanningBorrow<const c::NamedLambdaVariable>{};
        const auto facts = filter->argument()->type_annotations();
        c::validate_type_annotations(filter->argument()->data_type(), facts);
        auto argument = compile_child(filter->argument());
        const auto element_type = d::ListType::GetChildType(argument->GetReturnType());
        if (!element || !element->data_type().EqualsIncludingCollation(element_type) ||
            element->nullable() != (!facts || facts->contains_null().value_or(true)) ||
            !c::same_type_annotations(element->type_annotations(), facts ? facts->children().at(0) : c::TypeAnnotationsPtr{}) ||
            (parameters.size() == 2 && (!index || index->data_type() != d::LogicalType::INTEGER ||
                index->nullable() || index->type_annotations() || index->expr_id() == element->expr_id())))
            throw std::invalid_argument("ArrayFilter lambda parameter differs from its native input layout");
        CompilationScope local;
        local.parent = &scope;
        if (index) local.slots.push_back(d::LogicalType::BIGINT);
        local.slots.push_back(element_type);
        local.parameters.push_back({element, d::make_uniq<d::BoundReferenceExpression>(element_type, index ? 1 : 0)});
        if (index) local.parameters.push_back({index, bind_native_lambda_index(connection_).expression});
        const auto parameter_count = local.slots.size();
        auto predicate = compile_bound(filter->function_for_eval(), local);
        result = bind_native_list_filter(connection_, std::move(argument), std::move(predicate),
            parameter_count, std::move(local.native_captures));
    } else if (auto sort = access.cast<const c::ArraySort>(expression)) {
        if (!sort->check_input_data_types().is_success())
            throw std::invalid_argument("ArraySort requires a LIST/ARRAY input and INTEGER comparator result");
        const auto lambda = access.cast<const c::LambdaFunction>(sort->function());
        if (!lambda || lambda->arguments().size() != 2)
            throw std::invalid_argument("ArraySort requires a binary comparator lambda");
        std::vector<execution::PlanningBorrow<const c::NamedLambdaVariable>> parameters;
        (void)sort->bind([&](const c::Expression::Ptr &function, const c::HigherOrderFunction::ArgumentTypes &expected) {
            if (function != sort->function() || expected.size() != 2)
                throw std::invalid_argument("ArraySort comparator differs from its bound input contract");
            for (size_t i = 0; i < expected.size(); ++i) {
                const auto variable = access.cast<const c::NamedLambdaVariable>(lambda->arguments()[i]);
                if (!variable || (expected[i].second && !variable->nullable()) ||
                    !variable->data_type().EqualsIncludingCollation(expected[i].first.native_type) ||
                    !c::same_type_annotations(variable->type_annotations(), expected[i].first.annotations))
                    throw std::invalid_argument("ArraySort comparator parameter differs from its element type/NULL facts");
                for (const auto &previous : parameters) if (previous->expr_id() == variable->expr_id())
                    throw std::invalid_argument("ArraySort comparator parameters share an identity");
                parameters.push_back(variable);
            }
            return lambda;
        });
        auto argument = compile_child(sort->argument());
        CompilationScope local;
        local.parent = &scope; local.slots = {parameters[0]->data_type(), parameters[1]->data_type()};
        for (size_t i = 0; i < parameters.size(); ++i)
            local.parameters.push_back({parameters[i], d::make_uniq<d::BoundReferenceExpression>(local.slots[i], 1 - i)});
        auto comparator = compile_bound(sort->function_for_eval(), local);
        result = bind_native_list_sort(connection_, std::move(argument), std::move(comparator),
            std::move(local.native_captures));
    } else if (auto zip = access.cast<const c::ZipWith>(expression)) {
        if (!zip->check_argument_data_types().is_success())
            throw std::invalid_argument("ZipWith requires two LIST/ARRAY arguments");
        const auto lambda = access.cast<const c::LambdaFunction>(zip->function());
        if (!lambda || lambda->arguments().size() != 2)
            throw std::invalid_argument("ZipWith requires a binary lambda");
        std::vector<execution::PlanningBorrow<const c::NamedLambdaVariable>> parameters;
        (void)zip->bind([&](const c::Expression::Ptr &function, const c::HigherOrderFunction::ArgumentTypes &expected) {
            if (function != zip->function() || expected.size() != 2)
                throw std::invalid_argument("ZipWith lambda differs from its bound input contract");
            for (size_t i = 0; i < expected.size(); ++i) {
                const auto variable = access.cast<const c::NamedLambdaVariable>(lambda->arguments()[i]);
                if (!variable || !variable->nullable() ||
                    !variable->data_type().EqualsIncludingCollation(expected[i].first.native_type) ||
                    !c::same_type_annotations(variable->type_annotations(), expected[i].first.annotations))
                    throw std::invalid_argument("ZipWith lambda parameter must retain its nullable padded element type");
                for (const auto &previous : parameters) if (previous->expr_id() == variable->expr_id())
                    throw std::invalid_argument("ZipWith lambda parameters share an identity");
                parameters.push_back(variable);
            }
            return lambda;
        });
        auto left = compile_child(zip->left());
        const auto left_type = left->GetReturnType();
        CompilationScope left_scope;
        left_scope.parent = &scope; left_scope.slots = {left_type};
        auto right = compile_bound(zip->right(), left_scope);
        const auto right_type = right->GetReturnType();
        CompilationScope right_scope;
        right_scope.parent = &left_scope; right_scope.slots = {right_type, left_type};
        // Slot 1 is an already-computed left array, not a second evaluation.
        right_scope.native_captures.push_back(d::make_uniq<d::BoundReferenceExpression>(left_type, 0));
        d::vector<d::unique_ptr<d::Expression>> inputs;
        inputs.push_back(d::make_uniq<d::BoundReferenceExpression>(left_type, 1));
        inputs.push_back(d::make_uniq<d::BoundReferenceExpression>(right_type, 0));
        inputs.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false)));
        auto zipped = bind_native_scalar(connection_, "main", "list_zip", std::move(inputs));
        const auto entry_type = d::ListType::GetChildType(zipped->GetReturnType());
        if (!d::StructType::IsStruct(entry_type) || d::StructType::GetChildCount(entry_type) != 2)
            throw std::invalid_argument("ZipWith native zip lost its two positional elements");
        CompilationScope local;
        local.parent = &right_scope; local.slots = {entry_type};
        for (size_t i = 0; i < parameters.size(); ++i) {
            if (!d::StructType::GetChildType(entry_type, i).EqualsIncludingCollation(parameters[i]->data_type()))
                throw std::invalid_argument("ZipWith native zip changed an input element type");
            d::vector<d::unique_ptr<d::Expression>> fields;
            fields.push_back(d::make_uniq<d::BoundReferenceExpression>(entry_type, 0));
            fields.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(int32_t(i + 1))));
            local.parameters.push_back({parameters[i], bind_native_scalar(connection_, "main", "struct_extract_at", std::move(fields))});
        }
        auto body = compile_bound(zip->function_for_eval(), local);
        auto transformed = bind_native_list_transform(connection_, std::move(zipped), std::move(body), 1,
            std::move(local.native_captures));
        const auto null_guard = [&](const d::LogicalType &type, d::unique_ptr<d::Expression> value) {
            auto is_null = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
            is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
            return d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
                d::make_uniq<d::BoundConstantExpression>(d::Value(zip->data_type())), std::move(value));
        };
        auto right_invocation = bind_native_lambda_invoke(connection_, std::move(right),
            null_guard(right_type, std::move(transformed)), std::move(right_scope.native_captures));
        // Spark evaluates right only after a non-NULL left, and evaluates the
        // body only after both containers are non-NULL. list_zip itself treats
        // a NULL array as empty, so it must stay inside both native CASE guards.
        result = bind_native_lambda_invoke(connection_, std::move(left),
            null_guard(left_type, std::move(right_invocation)), std::move(left_scope.native_captures));
    } else if (auto zip = access.cast<const c::MapZipWith>(expression)) {
        if (!zip->check_input_data_types().is_success())
            throw std::invalid_argument("MapZipWith requires two MAP inputs with identical prepared key types");
        const auto lambda = access.cast<const c::LambdaFunction>(zip->function());
        if (!lambda || lambda->arguments().size() != 3)
            throw std::invalid_argument("MapZipWith requires a ternary lambda");
        std::vector<execution::PlanningBorrow<const c::NamedLambdaVariable>> parameters;
        (void)zip->bind([&](const c::Expression::Ptr &function, const c::HigherOrderFunction::ArgumentTypes &expected) {
            if (function != zip->function() || expected.size() != 3)
                throw std::invalid_argument("MapZipWith lambda differs from its bound input contract");
            for (size_t i = 0; i < expected.size(); ++i) {
                const auto variable = access.cast<const c::NamedLambdaVariable>(lambda->arguments()[i]);
                if (!variable || (expected[i].second && !variable->nullable()) ||
                    !variable->data_type().EqualsIncludingCollation(expected[i].first.native_type) ||
                    !c::same_type_annotations(variable->type_annotations(), expected[i].first.annotations))
                    throw std::invalid_argument("MapZipWith lambda parameter differs from its key/value NULL contract");
                for (const auto &previous : parameters) if (previous->expr_id() == variable->expr_id())
                    throw std::invalid_argument("MapZipWith lambda parameters share an identity");
                parameters.push_back(variable);
            }
            return lambda;
        });
        const auto key_type = parameters[0]->data_type();
        // map_concat uses native Value equality, map_extract_value uses the
        // ListSearchOp kernels. Keep only domains with the same equivalence;
        // collations, aliases, nested INTERVAL and specialized representations
        // require separate native evidence. Spark also excludes MAP keys.
        if (!map_key_comparisons_compatible(key_type) ||
            d::TypeVisitor::Contains(key_type, [](const d::LogicalType &type) {
                return type.HasExtensionInfo() || type.id() == d::LogicalTypeId::MAP;
            }))
            throw std::invalid_argument("MapZipWith key domain requires compatible native union and lookup comparison");
        auto left = compile_child(zip->left());
        const auto left_type = left->GetReturnType();
        CompilationScope left_scope;
        left_scope.parent = &scope; left_scope.slots = {left_type};
        auto right = compile_bound(zip->right(), left_scope);
        const auto right_type = right->GetReturnType();
        CompilationScope right_scope;
        right_scope.parent = &left_scope; right_scope.slots = {right_type, left_type};
        right_scope.native_captures.push_back(d::make_uniq<d::BoundReferenceExpression>(left_type, 0));
        const auto keys = [&](d::unique_ptr<d::Expression> map) {
            d::vector<d::unique_ptr<d::Expression>> args;
            args.push_back(std::move(map));
            return bind_native_scalar(connection_, "main", "map_keys", std::move(args));
        };
        const auto marker_map = [&](const d::LogicalType &type, d::idx_t slot) {
            auto input = keys(d::make_uniq<d::BoundReferenceExpression>(type, slot));
            d::vector<d::unique_ptr<d::Expression>> fields;
            fields.push_back(d::make_uniq<d::BoundReferenceExpression>(key_type, 0));
            fields.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::BOOLEAN)));
            auto entry = bind_native_struct(connection_, {"key", "value"}, std::move(fields));
            auto entries = bind_native_list_transform(connection_, std::move(input), std::move(entry), 1, {});
            d::vector<d::unique_ptr<d::Expression>> args;
            args.push_back(std::move(entries));
            return bind_native_scalar(connection_, "main", "map_from_entries", std::move(args));
        };
        // Only the key-only marker maps share a value type. Never cast the
        // original values to a common type just to discover the union of keys.
        d::vector<d::unique_ptr<d::Expression>> maps;
        maps.push_back(marker_map(left_type, 1));
        maps.push_back(marker_map(right_type, 0));
        auto union_keys = keys(bind_native_scalar(connection_, "main", "map_concat", std::move(maps)));
        CompilationScope local;
        local.parent = &right_scope; local.slots = {key_type, left_type, right_type};
        local.native_captures.push_back(d::make_uniq<d::BoundReferenceExpression>(left_type, 1));
        local.native_captures.push_back(d::make_uniq<d::BoundReferenceExpression>(right_type, 0));
        local.parameters.push_back({parameters[0], d::make_uniq<d::BoundReferenceExpression>(key_type, 0)});
        for (size_t i = 1; i < parameters.size(); ++i) {
            d::vector<d::unique_ptr<d::Expression>> args;
            args.push_back(d::make_uniq<d::BoundReferenceExpression>(local.slots[i], i));
            args.push_back(d::make_uniq<d::BoundReferenceExpression>(key_type, 0));
            auto value = bind_native_scalar(connection_, "main", "map_extract_value", std::move(args));
            if (!value->GetReturnType().EqualsIncludingCollation(parameters[i]->data_type()))
                throw std::invalid_argument("MapZipWith native lookup changed a value type");
            local.parameters.push_back({parameters[i], std::move(value)});
        }
        auto body = compile_bound(zip->function_for_eval(), local);
        d::vector<d::unique_ptr<d::Expression>> fields;
        fields.push_back(local.parameters[0].expression->Copy());
        fields.push_back(std::move(body));
        auto entry = bind_native_struct(connection_, {"key", "value"}, std::move(fields));
        auto entries = bind_native_list_transform(connection_, std::move(union_keys), std::move(entry), 1,
            std::move(local.native_captures));
        d::vector<d::unique_ptr<d::Expression>> args;
        args.push_back(std::move(entries));
        auto transformed = bind_native_scalar(connection_, "main", "map_from_entries", std::move(args));
        const auto null_guard = [&](const d::LogicalType &type, d::unique_ptr<d::Expression> value) {
            auto is_null = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
            is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
            return d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
                d::make_uniq<d::BoundConstantExpression>(d::Value(zip->data_type())), std::move(value));
        };
        auto right_invocation = bind_native_lambda_invoke(connection_, std::move(right),
            null_guard(right_type, std::move(transformed)), std::move(right_scope.native_captures));
        result = bind_native_lambda_invoke(connection_, std::move(left),
            null_guard(left_type, std::move(right_invocation)), std::move(left_scope.native_captures));
    } else if (auto aggregate = access.cast<const c::ArrayAggregate>(expression)) {
        if (!aggregate->check_input_data_types().is_success())
            throw std::invalid_argument("ArrayAggregate requires compatible argument and accumulator types");
        const auto merge = access.cast<const c::LambdaFunction>(aggregate->merge());
        const auto finish = access.cast<const c::LambdaFunction>(aggregate->finish());
        if (!merge || !finish || merge->arguments().size() != 2 || finish->arguments().size() != 1)
            throw std::invalid_argument("ArrayAggregate requires separate binary merge and unary finish lambdas");
        std::vector<execution::PlanningBorrow<const c::NamedLambdaVariable>> merge_parameters, finish_parameters;
        (void)aggregate->bind([&](const c::Expression::Ptr &function, const c::HigherOrderFunction::ArgumentTypes &expected) {
            const auto lambda = access.cast<const c::LambdaFunction>(function);
            if (!lambda || lambda->arguments().size() != expected.size())
                throw std::invalid_argument("ArrayAggregate lambda parameter arity differs");
            auto &parameters = function == aggregate->merge() ? merge_parameters : finish_parameters;
            for (size_t i = 0; i < expected.size(); ++i) {
                const auto parameter = access.cast<const c::NamedLambdaVariable>(lambda->arguments()[i]);
                if (!parameter || !parameter->data_type().EqualsIncludingCollation(expected[i].first.native_type) ||
                    (expected[i].second && !parameter->nullable()) ||
                    !c::same_type_annotations(parameter->type_annotations(), expected[i].first.annotations))
                    throw std::invalid_argument("ArrayAggregate lambda type/NULL facts differ from its input");
                for (const auto &previous : parameters) if (previous->expr_id() == parameter->expr_id())
                    throw std::invalid_argument("ArrayAggregate lambda parameters share an identity");
                parameters.push_back(parameter);
            }
            return lambda;
        });
        auto argument = compile_child(aggregate->argument());
        const auto array_type = argument->GetReturnType();
        const auto element_type = array_type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(array_type) :
            d::ArrayType::GetChildType(array_type);
        const auto accumulator_type = aggregate->zero()->data_type();
        CompilationScope guarded;
        guarded.parent = &scope; guarded.slots = {array_type};
        auto initial = compile_bound(aggregate->zero(), guarded);
        CompilationScope merging;
        merging.parent = &guarded; merging.slots = {element_type, accumulator_type};
        merging.parameters.push_back({merge_parameters[0], d::make_uniq<d::BoundReferenceExpression>(accumulator_type, 1)});
        merging.parameters.push_back({merge_parameters[1], d::make_uniq<d::BoundReferenceExpression>(element_type, 0)});
        auto body = compile_bound(aggregate->functions_for_eval()[0], merging);
        auto reduced = bind_native_list_fold(connection_, d::make_uniq<d::BoundReferenceExpression>(array_type, 0),
            std::move(initial), std::move(body), std::move(merging.native_captures));
        CompilationScope finishing;
        finishing.parent = &guarded; finishing.slots = {accumulator_type};
        finishing.parameters.push_back({finish_parameters[0], d::make_uniq<d::BoundReferenceExpression>(accumulator_type, 0)});
        auto finished_body = compile_bound(aggregate->functions_for_eval()[1], finishing);
        auto finished = bind_native_lambda_invoke(connection_, std::move(reduced), std::move(finished_body),
            std::move(finishing.native_captures));
        auto is_null = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
        is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(array_type, 0));
        auto guarded_body = d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
            d::make_uniq<d::BoundConstantExpression>(d::Value(aggregate->data_type())), std::move(finished));
        // The actual array is evaluated once. NULL skips zero/merge/finish;
        // empty arrays evaluate zero then finish, and every reached state is
        // owned by DuckDB's sequential reduce rather than planner row storage.
        result = bind_native_lambda_invoke(connection_, std::move(argument), std::move(guarded_body),
            std::move(guarded.native_captures));
    } else if (access.cast<const c::ArrayExists>(expression) || access.cast<const c::ArrayForAll>(expression)) {
        const auto exists = access.cast<const c::ArrayExists>(expression);
        const auto higher = access.cast<const c::SimpleHigherOrderFunction>(expression);
        if (!higher->check_argument_data_types().is_success())
            throw std::invalid_argument("array quantifier native compilation requires valid LIST/ARRAY input");
        const auto lambda = access.cast<const c::LambdaFunction>(higher->function());
        if (!lambda || lambda->arguments().size() != 1 ||
            !lambda->data_type().EqualsIncludingCollation(d::LogicalType::BOOLEAN))
            throw std::invalid_argument("array quantifier requires a BOOLEAN lambda with one element parameter");
        const auto element = access.cast<const c::NamedLambdaVariable>(lambda->arguments()[0]);
        const auto facts = higher->argument()->type_annotations();
        c::validate_type_annotations(higher->argument()->data_type(), facts);
        auto argument = compile_child(higher->argument());
        const auto type = argument->GetReturnType();
        const auto element_type = type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(type) :
            d::ArrayType::GetChildType(type);
        if (!element || !element->data_type().EqualsIncludingCollation(element_type) ||
            ((!facts || facts->contains_null().value_or(true)) && !element->nullable()) ||
            !c::same_type_annotations(element->type_annotations(), facts ? facts->children().at(0) : c::TypeAnnotationsPtr{}))
            throw std::invalid_argument("array quantifier lambda parameter differs from its native input layout");
        CompilationScope local;
        local.parent = &scope;
        // Reserve the original reducer's state slot before captures. Only the
        // element is a Spark lambda parameter; no planner-owned runtime state.
        local.slots = {element_type, d::LogicalType::BOOLEAN};
        local.parameters.push_back({element, d::make_uniq<d::BoundReferenceExpression>(element_type, 0)});
        auto predicate = compile_bound(higher->function_for_eval(), local);
        result = exists ? bind_native_list_exists(connection_, std::move(argument), std::move(predicate),
            std::move(local.native_captures)) :
            bind_native_list_for_all(connection_, std::move(argument), std::move(predicate), std::move(local.native_captures));
    } else if (auto filter = access.cast<const c::MapFilter>(expression)) {
        if (!filter->check_argument_data_types().is_success())
            throw std::invalid_argument("MapFilter native compilation requires valid MAP input");
        const auto lambda = access.cast<const c::LambdaFunction>(filter->function());
        if (!lambda || lambda->arguments().size() != 2 ||
            !lambda->data_type().EqualsIncludingCollation(d::LogicalType::BOOLEAN))
            throw std::invalid_argument("MapFilter requires a BOOLEAN lambda with key/value parameters");
        const auto parameters = lambda->arguments();
        const auto key = access.cast<const c::NamedLambdaVariable>(parameters[0]);
        const auto value = access.cast<const c::NamedLambdaVariable>(parameters[1]);
        const auto facts = filter->argument()->type_annotations();
        c::validate_type_annotations(filter->argument()->data_type(), facts);
        auto argument = compile_child(filter->argument());
        const auto map_type = argument->GetReturnType();
        if (!key || !value || key->expr_id() == value->expr_id() || key->nullable() ||
            map_type.id() != d::LogicalTypeId::MAP ||
            !key->data_type().EqualsIncludingCollation(d::MapType::KeyType(map_type)) ||
            !value->data_type().EqualsIncludingCollation(d::MapType::ValueType(map_type)) ||
            value->nullable() != (!facts || facts->contains_null().value_or(true)) ||
            !c::same_type_annotations(key->type_annotations(), facts ? facts->children().at(0) : c::TypeAnnotationsPtr{}) ||
            !c::same_type_annotations(value->type_annotations(), facts ? facts->children().at(1) : c::TypeAnnotationsPtr{}))
            throw std::invalid_argument("MapFilter lambda parameters differ from its native MAP layout");
        d::vector<d::unique_ptr<d::Expression>> entry_arguments;
        entry_arguments.push_back(std::move(argument));
        auto entries = bind_native_scalar(connection_, "main", "map_entries", std::move(entry_arguments));
        const auto entry_type = d::ListType::GetChildType(entries->GetReturnType());
        CompilationScope local;
        local.parent = &scope;
        local.slots.push_back(entry_type);
        const auto field = [&](int32_t ordinal) {
            d::vector<d::unique_ptr<d::Expression>> arguments;
            arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(entry_type, 0));
            arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(ordinal)));
            return bind_native_scalar(connection_, "main", "struct_extract_at", std::move(arguments));
        };
        local.parameters.push_back({key, field(1)});
        local.parameters.push_back({value, field(2)});
        // The native lambda has one physical entry parameter; the two Spark
        // variables are positional extracts from that same original entry.
        auto predicate = compile_bound(filter->function_for_eval(), local);
        auto filtered = bind_native_list_filter(connection_, std::move(entries), std::move(predicate),
            1, std::move(local.native_captures));
        d::vector<d::unique_ptr<d::Expression>> map_arguments;
        map_arguments.push_back(std::move(filtered));
        result = bind_native_scalar(connection_, "main", "map_from_entries", std::move(map_arguments));
    } else {
        return std::nullopt;
    }
    return CompileMatch(std::move(result));
}

CatalystExpressionCompiler::CompileMatch CatalystExpressionCompiler::compile_scalar_adapters(
        const c::Expression::Ptr &expression, CompilationScope &scope) const {
    auto access = execution::CurrentAccess::get();
    const auto compile_child = [&](const c::Expression::Ptr &child) { return compile_bound(child, scope); };
    d::unique_ptr<d::Expression> result;
    if (auto nullif = access.cast<const c::NullIf>(expression)) {
        if(!nullif->resolved())throw std::invalid_argument("NULLIF requires an analyzed replacement");
        result=compile_child(nullif->replacement());
    } else if (auto attempt = access.cast<const c::TryArithmeticExpression>(expression)) {
        if(!attempt->resolved())throw std::invalid_argument("TRY arithmetic wrapper requires a bound replacement");
        result=compile_child(attempt->replacement());
    } else if (auto attempt = access.cast<const c::TryEval>(expression)) {
        if(!attempt->resolved())throw std::invalid_argument("TryEval requires a resolved child");
        auto child=compile_child(attempt->child());
        // Native vector-to-row retry cannot repeat volatile work or scalar
        // subqueries. The fixed pure-throw error kernel has a separate native
        // repeatability proof; its optimizer volatility flag stays unchanged.
        // Binding and contract errors remain outside this runtime boundary.
        if(child->HasSubquery() || !native_try_child_is_repeatable(connection_, *child))
            throw std::invalid_argument("TryEval native execution does not admit subqueries or volatile expressions");
        auto native=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_TRY,child->GetReturnType());
        native->GetChildrenMutable().push_back(std::move(child));
        result=std::move(native);
    } else if (auto base64 = access.cast<const c::Base64>(expression)) {
        result=compile_bound(base64->replacement(),scope);
    } else if (auto base64 = access.cast<const c::Base64Encode>(expression)) {
        if(!base64->resolved() || base64->child()->data_type().HasAlias() ||
            base64->child()->data_type().HasExtensionInfo() || base64->child()->type_annotations())
            throw std::invalid_argument("Base64 native execution requires prepared BLOB input");
        auto input = compile_child(base64->child());
        const auto &provider = local_provider(connection_, LocalOp::Base64, base64->chunk_base64());
        // Bind a placeholder so that a NULL input still produces a computed VARCHAR.
        auto encoded = provider.scalar.bind_slots(connection_, {{d::LogicalType::BLOB}});
        if(!provider.chunked)result=std::move(encoded);
        else {
            // MIME output is ASCII. Native regexp chunks it into consecutive
            // groups of at most 76 bytes, then native string_agg inserts CRLF
            // only between groups. Neither operation evaluates the input again.
            d::vector<d::unique_ptr<d::Expression>> chunks;
            chunks.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR,0));
            chunks.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(".{1,76}")));
            auto split=bind_native_scalar(connection_,"main","regexp_extract_all",std::move(chunks));
            d::vector<d::unique_ptr<d::Expression>> join;
            join.push_back(std::move(split));
            join.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("string_agg")));
            join.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("\r\n")));
            auto joined=bind_native_scalar(connection_,"main","list_aggregate",std::move(join));
            if(joined->GetReturnType()!=d::LogicalType::VARCHAR)
                throw std::logic_error("Base64 native MIME join changed its VARCHAR result");
            // string_agg over zero chunks is NULL, but encoding an empty BLOB
            // returns an empty string. Preserve NULL input separately below.
            auto nonempty=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE,d::LogicalType::VARCHAR);
            nonempty->GetChildrenMutable().push_back(std::move(joined));
            nonempty->GetChildrenMutable().push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("")));
            auto is_null=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL,d::LogicalType::BOOLEAN);
            is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR,0));
            auto body=d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
                d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::VARCHAR)),std::move(nonempty));
            result=bind_native_lambda_invoke(connection_,std::move(encoded),std::move(body));
        }
        result=bind_native_lambda_invoke(connection_,std::move(input),std::move(result));
    } else if (auto find = access.cast<const c::FindInSet>(expression)) {
        if(!find->resolved())throw std::invalid_argument("FindInSet requires prepared string inputs");
        for(const auto &child:find->children()) {
            const auto type=child->data_type();
            if(!type.EqualsIncludingCollation(d::LogicalType::VARCHAR) || type.HasAlias() || type.HasExtensionInfo() || child->type_annotations())
                throw std::invalid_argument("FindInSet native execution requires binary VARCHAR inputs");
        }
        if(!d::Settings::Get<d::DefaultCollationSetting>(*connection_.context).empty())
            throw std::invalid_argument("FindInSet binary native execution requires an empty default collation");
        const auto &provider = set_provider(connection_, find->children().size());

        auto word=compile_child(find->left());
        CompilationScope word_scope;word_scope.parent=&scope;word_scope.slots={d::LogicalType::VARCHAR};
        auto set=compile_bound(find->right(),word_scope);
        const auto intrinsic=[&](d::ScalarFunction prototype,const char *name,
                d::vector<d::unique_ptr<d::Expression>> arguments) {
            d::unique_ptr<d::Expression> value;
            connection_.context->RunFunctionInTransaction([&] {
                prototype.SetName(name);
                d::FunctionBinder binder(*connection_.context);
                value=binder.BindScalarFunction(prototype,std::move(arguments),false);
            });
            if(!value)throw std::logic_error("FindInSet intrinsic binding returned no expression");
            return value;
        };
        d::vector<d::unique_ptr<d::Expression>> split_args;
        split_args.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR,0));
        split_args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(",")));
        auto fields=intrinsic(provider.split(),d::StringSplitFun::Name,std::move(split_args));
        d::vector<d::unique_ptr<d::Expression>> search_args;
        search_args.push_back(std::move(fields));
        search_args.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR,1));
        auto position=intrinsic(provider.position(),d::ListPositionFun::Name,std::move(search_args));
        if(position->GetReturnType()!=d::LogicalType::INTEGER)
            throw std::logic_error("FindInSet native position changed its INTEGER result");
        auto absent=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE,d::LogicalType::INTEGER);
        absent->GetChildrenMutable().push_back(std::move(position));
        absent->GetChildrenMutable().push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(0)));
        const auto guard=[&](d::unique_ptr<d::Expression> body) {
            auto is_null=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL,d::LogicalType::BOOLEAN);
            is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR,0));
            return d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
                d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::INTEGER)),std::move(body));
        };
        d::vector<d::unique_ptr<d::Expression>> captures;
        captures.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR,0));
        auto searched=bind_native_lambda_invoke(connection_,std::move(set),guard(std::move(absent)),std::move(captures));
        // BinaryExpression evaluates left once and skips right on NULL. Keep
        // both guards outside coalesce: NULL inputs are not an absent match.
        // A comma-containing word cannot equal any individual split field.
        result=bind_native_lambda_invoke(connection_,std::move(word),guard(std::move(searched)),std::move(word_scope.native_captures));
    } else if (auto transform = access.cast<const c::TransformKeys>(expression)) {
        if (!transform->check_input_data_types().is_success())
            throw std::invalid_argument("TransformKeys requires a MAP argument and a legal result key type");
        const auto lambda = access.cast<const c::LambdaFunction>(transform->function());
        if (!lambda || lambda->arguments().size() != 2)
            throw std::invalid_argument("TransformKeys requires a binary lambda");
        std::vector<execution::PlanningBorrow<const c::NamedLambdaVariable>> parameters;
        (void)transform->bind([&](const c::Expression::Ptr &function, const c::HigherOrderFunction::ArgumentTypes &expected) {
            if (function != transform->function() || expected.size() != 2)
                throw std::invalid_argument("TransformKeys lambda differs from its bound input contract");
            for (size_t i = 0; i < expected.size(); ++i) {
                const auto variable = access.cast<const c::NamedLambdaVariable>(lambda->arguments()[i]);
                if (!variable || (expected[i].second && !variable->nullable()) ||
                    !variable->data_type().EqualsIncludingCollation(expected[i].first.native_type) ||
                    !c::same_type_annotations(variable->type_annotations(), expected[i].first.annotations))
                    throw std::invalid_argument("TransformKeys lambda parameter type/NULL facts differ from its MAP input");
                for (const auto &previous : parameters) if (previous->expr_id() == variable->expr_id())
                    throw std::invalid_argument("TransformKeys lambda parameters share an identity");
                parameters.push_back(variable);
            }
            return lambda;
        });
        const auto key_type = transform->function()->data_type();
        if (!map_key_comparisons_compatible(key_type, true) ||
            d::TypeVisitor::Contains(key_type, [](const d::LogicalType &type) { return type.HasExtensionInfo(); }))
            throw std::invalid_argument("TransformKeys result key domain requires compatible native MAP equality");
        auto argument = compile_child(transform->argument());
        d::vector<d::unique_ptr<d::Expression>> args;
        args.push_back(std::move(argument));
        auto input = bind_native_scalar(connection_, "main", "map_entries", std::move(args));
        const auto input_entry_type = d::ListType::GetChildType(input->GetReturnType());
        CompilationScope local;
        local.parent = &scope; local.slots = {input_entry_type};
        const auto field = [&](int32_t ordinal) {
            d::vector<d::unique_ptr<d::Expression>> fields;
            fields.push_back(d::make_uniq<d::BoundReferenceExpression>(input_entry_type, 0));
            fields.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(ordinal)));
            return bind_native_scalar(connection_, "main", "struct_extract_at", std::move(fields));
        };
        local.parameters.push_back({parameters[0], field(1)});
        local.parameters.push_back({parameters[1], field(2)});
        auto key = compile_bound(transform->function_for_eval(), local);
        d::vector<d::unique_ptr<d::Expression>> fields;
        fields.push_back(std::move(key));
        fields.push_back(field(2));
        auto entry = bind_native_struct(connection_, {"key", "value"}, std::move(fields));
        auto entries = bind_native_list_transform(connection_, std::move(input), std::move(entry), 1,
            std::move(local.native_captures));
        if (!transform->last_win()) {
            d::vector<d::unique_ptr<d::Expression>> maps;
            maps.push_back(std::move(entries));
            result = bind_native_scalar(connection_, "main", "map_from_entries", std::move(maps));
        } else {
            // Evaluate every transformed key before validation, as source
            // TransformKeys does. Fold only the resulting native entries.
            // map_concat keeps the first key position and overwrites its value.
            const auto entry_type = d::ListType::GetChildType(entries->GetReturnType());
            d::vector<d::unique_ptr<d::Expression>> singleton_args;
            singleton_args.push_back(d::make_uniq<d::BoundReferenceExpression>(entry_type, 0));
            auto singleton = bind_native_scalar(connection_, "main", "list_value", std::move(singleton_args));
            d::vector<d::unique_ptr<d::Expression>> map_args;
            map_args.push_back(std::move(singleton));
            auto single_map = bind_native_scalar(connection_, "main", "map_from_entries", std::move(map_args));
            d::vector<d::unique_ptr<d::Expression>> merge_args;
            merge_args.push_back(d::make_uniq<d::BoundReferenceExpression>(transform->data_type(), 1));
            merge_args.push_back(std::move(single_map));
            auto merge = bind_native_scalar(connection_, "main", "map_concat", std::move(merge_args));
            d::vector<d::unique_ptr<d::Expression>> initial_args;
            initial_args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::LIST(entry_type, {})));
            auto initial = bind_native_scalar(connection_, "main", "map_from_entries", std::move(initial_args));
            result = bind_native_list_fold(connection_, std::move(entries), std::move(initial), std::move(merge));
        }
    } else if (auto transform = access.cast<const c::TransformValues>(expression)) {
        if (!transform->check_argument_data_types().is_success())
            throw std::invalid_argument("TransformValues native compilation requires valid MAP argument");
        auto argument=compile_child(transform->argument());
        auto key=transform->key_variable(), value=transform->value_variable();
        if (key->expr_id()==value->expr_id()) throw std::invalid_argument("duplicate lambda parameter identity");
        const auto map_type=argument->GetReturnType();
        if (map_type.id()!=d::LogicalTypeId::MAP ||
            !key->data_type().EqualsIncludingCollation(d::MapType::KeyType(map_type)) ||
            !value->data_type().EqualsIncludingCollation(d::MapType::ValueType(map_type)))
            throw std::invalid_argument("TransformValues parameter type differs from native MAP layout");
        d::vector<d::unique_ptr<d::Expression>> entry_args;entry_args.push_back(std::move(argument));
        auto entries=bind_native_scalar(connection_,"main","map_entries",std::move(entry_args));
        const auto entry_type=d::ListType::GetChildType(entries->GetReturnType());
        CompilationScope local;local.parent=&scope;local.slots.push_back(entry_type);
        const auto field=[&](int ordinal) {
            d::vector<d::unique_ptr<d::Expression>> args;
            args.push_back(d::make_uniq<d::BoundReferenceExpression>(entry_type,0));
            args.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(ordinal)));
            return bind_native_scalar(connection_,"main","struct_extract_at",std::move(args));
        };
        local.parameters.push_back({key,field(1)});
        local.parameters.push_back({value,field(2)});
        const auto physical_parameter_count=local.slots.size();
        auto body=compile_bound(transform->function_for_eval(),local);
        d::vector<d::unique_ptr<d::Expression>> fields;
        fields.push_back(local.parameters[0].expression->Copy());fields.push_back(std::move(body));
        auto entry=bind_native_struct(connection_,{"key","value"},std::move(fields));
        auto transformed=bind_native_list_transform(connection_,std::move(entries),std::move(entry),
            physical_parameter_count,std::move(local.native_captures));
        d::vector<d::unique_ptr<d::Expression>> map_args;map_args.push_back(std::move(transformed));
        result=bind_native_scalar(connection_,"main","map_from_entries",std::move(map_args));
    } else if (auto encoding = access.cast<const c::Bin>(expression)) {
        result=restore_native_bin(connection_,*encoding);
        const auto argument=compile_child(encoding->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node) {
            if (reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::logic_error("Native encoding argument layout differs");
            node=argument->Copy();
        });
    } else if (auto encoding = access.cast<const c::Hex>(expression)) {
        result=restore_native_hex(connection_,*encoding);
        const auto argument=compile_child(encoding->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node) {
            if (reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::logic_error("Native encoding argument layout differs");
            node=argument->Copy();
        });
    } else if (auto round = access.cast<const c::RoundBase>(expression)) {
        result=restore_native_round(connection_,*round);
        const auto argument=compile_child(round->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node) {
            if (reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::logic_error("Native round argument layout differs");
            node=argument->Copy();
        });
    } else if (auto factorial = access.cast<const c::Factorial>(expression)) {
        result=restore_native_factorial(connection_,*factorial);
        const auto argument=compile_child(factorial->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node) {
            if (reference.Index()!=0 || !reference.GetReturnType().EqualsIncludingCollation(argument->GetReturnType()))
                throw std::logic_error("Native factorial argument layout differs");
            node=argument->Copy();
        });
    } else if (auto math = access.cast<const c::UnaryMathExpression>(expression)) {
        result = restore_native_unary_math(connection_, *math);
        auto child = compile_child(math->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(child->GetReturnType()))
                throw std::invalid_argument("native unary math argument differs from bound input");
            node = child->Copy();
        });
    } else if (auto shift = access.cast<const c::BitShiftOperation>(expression)) {
        if (!shift->resolved()) throw std::invalid_argument("bit shift requires prepared INTEGER/BIGINT target and INTEGER count");
        for (const auto &child : shift->children()) {
            const auto type = child->data_type();
            if (type.HasAlias() || type.HasExtensionInfo() || child->type_annotations())
                throw std::invalid_argument("bit shift native execution requires qualified unannotated inputs");
        }
        auto target = compile_child(shift->left());
        const auto type = target->GetReturnType();
        CompilationScope target_scope;
        target_scope.parent = &scope;
        target_scope.slots = {type};
        auto count = compile_bound(shift->right(), target_scope);
        // JVM shifts use only the low 5/6 count bits, including for negative
        // counts. Inner frame: [count, already-computed target].
        d::vector<d::unique_ptr<d::Expression>> mask;
        mask.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::INTEGER, 0));
        mask.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(type == d::LogicalType::INTEGER ? 31 : 63)));
        auto distance = bind_native_binary_intrinsic(connection_, c::BinaryArithmeticKind::BitwiseAnd, std::move(mask));
        d::unique_ptr<d::Expression> value = d::make_uniq<d::BoundReferenceExpression>(type, 1);
        const bool bit_string = shift->kind() != c::BitShiftKind::Right;
        if (bit_string) {
            // Native BIT casts preserve the full 32/64-bit representation.
            // BIT shifts truncate/fill at that width, unlike signed native
            // left shift, which rejects negatives and arithmetic overflow.
            value = bind_native_cast(connection_, std::move(value), d::LogicalType::BIT);
        } else {
            distance = bind_native_cast(connection_, std::move(distance), type);
        }
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(std::move(value));
        arguments.push_back(std::move(distance));
        auto body = bind_native_scalar(connection_, "main", shift->kind() == c::BitShiftKind::Left ? "<<" : ">>", std::move(arguments), true);
        if (bit_string) {
            if (body->GetReturnType() != d::LogicalType::BIT) throw std::logic_error("native BIT shift result changed");
            body = bind_native_cast(connection_, std::move(body), type);
        }
        if (body->GetReturnType() != type) throw std::logic_error("native bit shift public result width changed");
        const auto guard = [&](const d::LogicalType &input_type, d::unique_ptr<d::Expression> operation) {
            auto is_null = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
            is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(input_type, 0));
            return d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
                d::make_uniq<d::BoundConstantExpression>(d::Value(type)), std::move(operation));
        };
        d::vector<d::unique_ptr<d::Expression>> captures;
        captures.push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
        auto operation = bind_native_lambda_invoke(connection_, std::move(count), guard(d::LogicalType::INTEGER, std::move(body)), std::move(captures));
        result = bind_native_lambda_invoke(connection_, std::move(target), guard(type, std::move(operation)), std::move(target_scope.native_captures));
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow())
            result = d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto bit = access.cast<const c::BitwiseGet>(expression)) {
        if (!bit->resolved()) throw std::invalid_argument("BitwiseGet requires prepared target and INTEGER position");
        for (const auto &child : bit->children()) {
            const auto type = child->data_type();
            if (type.HasAlias() || type.HasExtensionInfo() || child->type_annotations())
                throw std::invalid_argument("BitwiseGet native execution requires qualified unannotated inputs");
        }
        auto target = compile_child(bit->left());
        const auto target_type = target->GetReturnType();
        CompilationScope target_scope;
        target_scope.parent = &scope;
        target_scope.slots = {target_type};
        auto position = compile_bound(bit->right(), target_scope);
        // Inner frame: [position, already-computed target]. Range checking
        // uses the original target width, before its native BIGINT promotion.
        const auto pos = [&] { return d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::INTEGER, 0); };
        auto negative = bind_native_comparison(connection_, pos(),
            d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(0)), d::ExpressionType::COMPARE_LESSTHAN);
        auto past_end = bind_native_comparison(connection_, pos(),
            d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(bit->bit_size())), d::ExpressionType::COMPARE_GREATERTHANOREQUALTO);
        auto invalid = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR,
            std::move(negative), std::move(past_end));
        d::vector<d::unique_ptr<d::Expression>> message;
        message.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(
            "INVALID_PARAMETER_VALUE.BIT_POSITION_RANGE: " + bit->pretty_name() + " pos=")));
        message.push_back(bind_native_cast(connection_, pos(), d::LogicalType::VARCHAR));
        message.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value("; expected 0 <= pos < " + std::to_string(bit->bit_size()))));
        auto error = bind_native_cast(connection_, bind_native_error(connection_,
            bind_native_scalar(connection_, "main", "concat", std::move(message))), d::LogicalType::TINYINT);
        d::vector<d::unique_ptr<d::Expression>> shifted;
        shifted.push_back(bind_native_cast(connection_, d::make_uniq<d::BoundReferenceExpression>(target_type, 1), d::LogicalType::BIGINT));
        shifted.push_back(bind_native_cast(connection_, pos(), d::LogicalType::BIGINT));
        auto value = bind_native_scalar(connection_, "main", ">>", std::move(shifted), true);
        if (value->GetReturnType() != d::LogicalType::BIGINT)
            throw std::logic_error("BitwiseGet native shift result differs from BIGINT");
        d::vector<d::unique_ptr<d::Expression>> masked;
        masked.push_back(std::move(value));
        masked.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
        value = bind_native_binary_intrinsic(connection_, c::BinaryArithmeticKind::BitwiseAnd, std::move(masked));
        value = bind_native_cast(connection_, std::move(value), d::LogicalType::TINYINT);
        d::unique_ptr<d::Expression> body = d::make_uniq<d::BoundCaseExpression>(std::move(invalid), std::move(error), std::move(value));
        const auto guard = [&](const d::LogicalType &type, d::unique_ptr<d::Expression> operation) {
            auto is_null = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
            is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
            return d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
                d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::TINYINT)), std::move(operation));
        };
        d::vector<d::unique_ptr<d::Expression>> captures;
        captures.push_back(d::make_uniq<d::BoundReferenceExpression>(target_type, 0));
        auto operation = bind_native_lambda_invoke(connection_, std::move(position), guard(d::LogicalType::INTEGER, std::move(body)), std::move(captures));
        result = bind_native_lambda_invoke(connection_, std::move(target), guard(target_type, std::move(operation)), std::move(target_scope.native_captures));
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow())
            result = d::ExpressionBarrier::Wrap(std::move(result));
    } else if (access.cast<const c::BitwiseNot>(expression) || access.cast<const c::BitwiseCount>(expression)) {
        const auto child = expression->children()[0];
        const auto type = child->data_type();
        if (!expression->resolved() || type.HasAlias() || type.HasExtensionInfo() || child->type_annotations())
            throw std::invalid_argument("native unary bitwise execution requires prepared unannotated inputs");
        auto slot = d::make_uniq<d::BoundReferenceExpression>(type, 0);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        d::unique_ptr<d::Expression> body;
        if (access.cast<const c::BitwiseNot>(expression)) {
            arguments.push_back(std::move(slot));
            body = bind_native_scalar(connection_, "main", "~", std::move(arguments), true);
        } else {
            // Spark Long.bitCount sign-extends all signed input widths. Native
            // bit_count uses the argument's own width, so prepare BIGINT first.
            // The same native cast maps Boolean to 0/1 without a row evaluator.
            arguments.push_back(bind_native_cast(connection_, std::move(slot), d::LogicalType::BIGINT));
            body = bind_native_scalar(connection_, "main", "bit_count", std::move(arguments));
            if (body->GetReturnType() != d::LogicalType::TINYINT)
                throw std::logic_error("native BIGINT bit count result differs from TINYINT");
            body = bind_native_cast(connection_, std::move(body), d::LogicalType::INTEGER);
        }
        if (!body->GetReturnType().EqualsIncludingCollation(expression->data_type()))
            throw std::logic_error("native unary bitwise public result type changed");
        result = bind_native_lambda_invoke(connection_, compile_child(child), std::move(body));
    } else {
        return std::nullopt;
    }
    return CompileMatch(std::move(result));
}

CatalystExpressionCompiler::CompileMatch CatalystExpressionCompiler::compile_binary_arithmetic(
        const c::Expression::Ptr &expression, CompilationScope &scope) const {
    auto access = execution::CurrentAccess::get();
    const auto compile_child = [&](const c::Expression::Ptr &child) { return compile_bound(child, scope); };
    d::unique_ptr<d::Expression> result;
    if (auto division = access.cast<const c::DivModLike>(expression);
            division && native_division_guard(*division) != DivisionPolicy::Native) {
        // DivModLike evaluates the divisor once. Its NULL/legacy-zero branch
        // skips the dividend. The inner frame is [dividend, divisor], exactly
        // the slots of the authenticated native binary operation.
        const auto policy = native_division_guard(*division);
        const auto type = division->data_type();
        auto right = compile_child(division->right());
        const auto divisor = right->GetReturnType();
        CompilationScope frame;
        frame.parent = &scope;
        frame.slots = {divisor};
        auto left = compile_bound(division->left(), frame);
        const auto dividend = left->GetReturnType();
        if (auto remainder = access.cast<const c::Remainder>(expression)) {
            d::vector<d::unique_ptr<d::Expression>> slots;
            slots.push_back(d::make_uniq<d::BoundReferenceExpression>(dividend, 0));
            slots.push_back(d::make_uniq<d::BoundReferenceExpression>(divisor, 1));
            result = compile_native_remainder(connection_, *remainder, std::move(slots));
        } else {
            result = restore_native_binary_arithmetic(connection_, *division);
        }
        const auto null_result = [&] { return d::make_uniq<d::BoundConstantExpression>(d::Value(type)); };
        const auto if_null = [&](const d::LogicalType &input, d::unique_ptr<d::Expression> body) {
            auto test = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
            test->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(input, 0));
            return d::make_uniq<d::BoundCaseExpression>(std::move(test), null_result(), std::move(body));
        };
        auto zero = bind_native_comparison(connection_,
            d::make_uniq<d::BoundReferenceExpression>(divisor, policy == DivisionPolicy::Error ? 1 : 0),
            d::make_uniq<d::BoundConstantExpression>(d::Value::Numeric(divisor, int64_t(0))), d::ExpressionType::COMPARE_EQUAL);
        if (policy == DivisionPolicy::Error) {
            // DuckDB 2.0.0 binds floating // with BindDivisionByZero even
            // in IEEE mode. Use it only on zero, with the same value slots.
            // The volatile error() builtin would prevent folding VALUES.
            d::vector<d::unique_ptr<d::Expression>> checked;
            checked.push_back(d::make_uniq<d::BoundReferenceExpression>(dividend, 0));
            checked.push_back(d::make_uniq<d::BoundReferenceExpression>(divisor, 1));
            auto on_zero = bind_native_binary_intrinsic(connection_, c::BinaryArithmeticKind::IntegralDivide,
                std::move(checked));
            if (!on_zero->GetReturnType().EqualsIncludingCollation(type))
                throw std::invalid_argument("native zero guard differs from bound arithmetic type");
            result = d::make_uniq<d::BoundCaseExpression>(std::move(zero), std::move(on_zero), std::move(result));
        }
        d::vector<d::unique_ptr<d::Expression>> captures;
        captures.push_back(d::make_uniq<d::BoundReferenceExpression>(divisor, 0));
        result = bind_native_lambda_invoke(connection_, std::move(left), if_null(dividend, std::move(result)),
            std::move(captures));
        if (policy == DivisionPolicy::Null)
            result = d::make_uniq<d::BoundCaseExpression>(std::move(zero), null_result(), std::move(result));
        result = bind_native_lambda_invoke(connection_, std::move(right), if_null(divisor, std::move(result)),
            std::move(frame.native_captures));
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow())
            result = d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto remainder = access.cast<const c::Remainder>(expression)) {
        (void)restore_native_binary_arithmetic(connection_,*remainder);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for(const auto &child:remainder->children())arguments.push_back(compile_child(child));
        result=compile_native_remainder(connection_,*remainder,std::move(arguments));
        if((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow())result=d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto arithmetic = access.cast<const c::BinaryArithmetic>(expression)) {
        result = restore_native_binary_arithmetic(connection_, *arithmetic);
        if(arithmetic->eval_mode()==c::EvalMode::Try || c::is_bitwise_arithmetic(arithmetic->kind())) {
            // Spark BinaryArithmetic evaluates each operand before entering
            // its TRY block. Freeze those values in separate invoke frames;
            // only the native operation on references may be retried/caught.
            // Fixed LEGACY bitwise nodes use the same NULL/operand order but
            // their restored operation has no TRY wrapper.
            const auto output_type=result->GetReturnType();
            auto left=compile_child(arithmetic->left());
            const auto left_type=left->GetReturnType();
            CompilationScope left_scope;left_scope.parent=&scope;left_scope.slots={left_type};
            auto right=compile_bound(arithmetic->right(),left_scope);
            const auto right_type=right->GetReturnType();
            d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result,[&](auto &reference,auto &node) {
                const auto index=reference.Index();
                if(index>1 || !reference.GetReturnType().EqualsIncludingCollation(index?right_type:left_type))
                    throw std::invalid_argument("native guarded arithmetic slot differs from bound operand");
                // The inner frame is [right, already-computed left].
                node=d::make_uniq<d::BoundReferenceExpression>(reference.GetReturnType(),index?0:1);
            });
            const auto guard=[&](const d::LogicalType &type,d::unique_ptr<d::Expression> body) {
                auto is_null=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL,d::LogicalType::BOOLEAN);
                is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(type,0));
                return d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
                    d::make_uniq<d::BoundConstantExpression>(d::Value(output_type)),std::move(body));
            };
            d::vector<d::unique_ptr<d::Expression>> captures;
            captures.push_back(d::make_uniq<d::BoundReferenceExpression>(left_type,0));
            auto operation=bind_native_lambda_invoke(connection_,std::move(right),guard(right_type,std::move(result)),std::move(captures));
            result=bind_native_lambda_invoke(connection_,std::move(left),guard(left_type,std::move(operation)),std::move(left_scope.native_captures));
        } else {
            d::vector<d::unique_ptr<d::Expression>> arguments;
            for (const auto &child : arithmetic->children()) arguments.push_back(compile_child(child));
            d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
                if (reference.Index() >= arguments.size() || !reference.GetReturnType().EqualsIncludingCollation(arguments[reference.Index()]->GetReturnType()))
                    throw std::invalid_argument("native binary arithmetic slot differs from bound input");
                node = arguments[reference.Index()]->Copy();
            });
            // Filters/Join predicates must retain checked arithmetic in their
            // candidate-row domain. This includes nested and non-offset arithmetic.
            if ((preserve_checked_arithmetic_ || scope.boolean_context()) && arithmetic->eval_mode()==c::EvalMode::Ansi && result->CanThrow())
                result=d::ExpressionBarrier::Wrap(std::move(result));
        }
    } else {
        return std::nullopt;
    }
    return CompileMatch(std::move(result));
}

CatalystExpressionCompiler::CompileMatch CatalystExpressionCompiler::compile_arithmetic_and_predicates(
        const c::Expression::Ptr &expression, CompilationScope &scope) const {
    auto access = execution::CurrentAccess::get();
    const auto compile_child = [&](const c::Expression::Ptr &child) { return compile_bound(child, scope); };
    d::unique_ptr<d::Expression> result;
    if (auto last = access.cast<const c::LastDay>(expression)) {
        const auto type = last->child()->data_type();
        if (!last->resolved() || type != d::LogicalType::DATE || type.HasAlias() ||
                type.HasExtensionInfo() || last->child()->type_annotations())
            throw std::invalid_argument("LastDay native execution requires prepared DATE input");
        const auto &provider = local_provider(connection_, LocalOp::LastDay);
        auto body = provider.scalar.bind_slots(connection_, {{d::LogicalType::DATE}});
        result = bind_native_lambda_invoke(connection_, compile_child(last->child()), std::move(body));
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow())
            result = d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto difference = access.cast<const c::DateDiff>(expression)) {
        if (!difference->resolved()) throw std::invalid_argument("DateDiff requires prepared DATE inputs");
        for (const auto &child : difference->children()) {
            const auto type = child->data_type();
            if (type != d::LogicalType::DATE || type.HasAlias() || type.HasExtensionInfo() || child->type_annotations())
                throw std::invalid_argument("DateDiff native execution requires qualified DATE inputs");
        }
        auto end = compile_child(difference->end_date());
        CompilationScope end_scope;
        end_scope.parent = &scope;
        end_scope.slots = {d::LogicalType::DATE};
        auto start = compile_bound(difference->start_date(), end_scope);
        // The inner invoke frame is [start, already-computed end]. Native
        // subtraction owns day arithmetic, including its sentinel behavior.
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::DATE, 1));
        arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::DATE, 0));
        auto body = bind_native_binary_intrinsic(connection_, c::BinaryArithmeticKind::Subtract, std::move(arguments));
        if (body->GetReturnType() != d::LogicalType::BIGINT)
            throw std::logic_error("DateDiff native subtraction result differs from BIGINT");
        body = bind_native_cast(connection_, std::move(body), d::LogicalType::INTEGER);
        const auto guard = [&](d::unique_ptr<d::Expression> value) {
            auto is_null = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
            is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::DATE, 0));
            return d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
                d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::INTEGER)), std::move(value));
        };
        d::vector<d::unique_ptr<d::Expression>> captures;
        captures.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::DATE, 0));
        auto operation = bind_native_lambda_invoke(connection_, std::move(start), guard(std::move(body)), std::move(captures));
        // Source BinaryExpression skips start when end is NULL, and skips
        // arithmetic when start is NULL. Each non-NULL operand executes once.
        result = bind_native_lambda_invoke(connection_, std::move(end), guard(std::move(operation)), std::move(end_scope.native_captures));
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow())
            result = d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto field = access.cast<const c::GetDateField>(expression)) {
        const auto input_type=field->child()->data_type();
        if(!field->resolved() || input_type!=d::LogicalType::DATE || input_type.HasAlias() ||
            input_type.HasExtensionInfo() || field->child()->type_annotations())
            throw std::invalid_argument("date field native execution requires prepared DATE input");
        const char *name=nullptr;
        switch(field->kind()) {
        case c::DateFieldKind::Year:name="year";break;
        case c::DateFieldKind::YearOfWeek:name="isoyear";break;
        case c::DateFieldKind::Quarter:name="quarter";break;
        case c::DateFieldKind::Month:name="month";break;
        case c::DateFieldKind::DayOfMonth:name="day";break;
        case c::DateFieldKind::DayOfYear:name="dayofyear";break;
        case c::DateFieldKind::DayOfWeek:name="dayofweek";break;
        case c::DateFieldKind::WeekDay:name="isodow";break;
        case c::DateFieldKind::WeekOfYear:name="week";break;
        case c::DateFieldKind::MonthName:name="monthname";break;
        case c::DateFieldKind::DayName:name="dayname";break;
        }
        if(!name)throw std::invalid_argument("date field native kind is not supported");
        auto input=compile_child(field->child());
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::DATE,0));
        auto value=bind_native_scalar(connection_,"main",name,std::move(arguments));
        const bool text=field->kind()==c::DateFieldKind::MonthName || field->kind()==c::DateFieldKind::DayName;
        if(text) {
            if(value->GetReturnType()!=d::LogicalType::VARCHAR)throw std::logic_error("date name native result differs from VARCHAR");
            // Native fixed English calendar names; the source requests their
            // three-letter abbreviations. Infinity/NULL propagation stays native.
            d::vector<d::unique_ptr<d::Expression>> prefix;
            prefix.push_back(std::move(value));
            prefix.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(3)));
            value=bind_native_scalar(connection_,"main","left",std::move(prefix));
        } else {
            if(value->GetReturnType()!=d::LogicalType::BIGINT)throw std::logic_error("date field native result differs from BIGINT");
            if(field->kind()==c::DateFieldKind::DayOfWeek || field->kind()==c::DateFieldKind::WeekDay) {
                d::vector<d::unique_ptr<d::Expression>> shifted;
                shifted.push_back(std::move(value));
                shifted.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(1)));
                value=bind_native_binary_intrinsic(connection_,field->kind()==c::DateFieldKind::DayOfWeek?
                    c::BinaryArithmeticKind::Add:c::BinaryArithmeticKind::Subtract,std::move(shifted));
            }
            value=bind_native_cast(connection_,std::move(value),d::LogicalType::INTEGER);
        }
        if(value->GetReturnType()!=field->data_type())throw std::logic_error("date field public result type changed");
        result=bind_native_lambda_invoke(connection_,std::move(input),std::move(value));
    } else if (auto date = access.cast<const c::DateAdd>(expression)) {
        if (!date->resolved()) throw std::invalid_argument("DateAdd requires DATE and prepared day count");
        result = bind_native_date_days(connection_, false, compile_child(date->start_date()), compile_child(date->days()));
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow()) result=d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto date = access.cast<const c::DateSub>(expression)) {
        if (!date->resolved()) throw std::invalid_argument("DateSub requires DATE and prepared day count");
        result = bind_native_date_days(connection_, true, compile_child(date->start_date()), compile_child(date->days()));
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow()) result=d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto arithmetic = access.cast<const c::UnaryArithmeticExpression>(expression)) {
        result = restore_native_unary_arithmetic(connection_, *arithmetic);
        auto child = compile_child(arithmetic->child());
        d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(result, [&](auto &reference, auto &node) {
            if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(child->GetReturnType()))
                throw std::invalid_argument("native unary arithmetic slot differs from bound input");
            node = child->Copy();
        });
        if ((preserve_checked_arithmetic_ || scope.boolean_context()) && arithmetic->fail_on_error() && result->CanThrow())
            result=d::ExpressionBarrier::Wrap(std::move(result));
    } else if (auto positive = access.cast<const c::UnaryPositive>(expression)) {
        if (!positive->resolved()) throw std::invalid_argument("UnaryPositive requires prepared numeric or interval input");
        result = compile_child(positive->replacement());
    } else if (auto updated = access.cast<const c::UpdateFields>(expression)) {
        // Same symbolic evalExpr as upstream; all value computation stays in
        // native CASE/struct construction/extraction, with no row interpreter.
        auto rebound = bind_update_fields(updated);
        if (!(rebound->native_binding() == updated->native_binding()))
            throw std::invalid_argument("Native UpdateFields binding changed since analysis");
        result = compile_child(updated->eval_expr());
    } else if (auto array = access.cast<const c::CreateArray>(expression)) {
        const auto check = array->check_input_data_types();
        if (check.is_failure()) throw std::invalid_argument(check.message);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &element : array->children()) arguments.push_back(compile_child(element));
        result = bind_native_scalar(connection_, "main", "list_value", std::move(arguments));
        if (array->children().empty() && array->use_string_type_when_empty())
            result = bind_native_cast(connection_, std::move(result), array->data_type());
    } else if (auto map = access.cast<const c::CreateMap>(expression)) {
        const auto check = map->check_input_data_types();
        if (check.is_failure()) throw std::invalid_argument(check.message);
        auto keys = compile_child(c::NodeFactory<c::CreateArray>::make(access, map->keys(), map->use_string_type_when_empty()));
        auto values = compile_child(c::NodeFactory<c::CreateArray>::make(access, map->values(), map->use_string_type_when_empty()));
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(std::move(keys));
        arguments.push_back(std::move(values));
        result = bind_native_scalar(connection_, "main", "map", std::move(arguments));
    } else if (auto entries = access.cast<const c::MapFromEntries>(expression)) {
        if (!entries->resolved() || !entries->check_input_data_types().is_success())
            throw std::invalid_argument("MapFromEntries requires prepared entry pairs");
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(entries->child()));
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(entries->last_win())));
        result = bind_native_scalar(connection_, "main", "map_from_entries_spark", std::move(arguments));
    } else if (auto entries = access.cast<const c::MapEntries>(expression)) {
        if (!entries->resolved() || !entries->check_input_data_types().is_success())
            throw std::invalid_argument("MapEntries requires a prepared MAP");
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(entries->child()));
        result = bind_native_scalar(connection_, "main", "map_entries", std::move(arguments));
    } else if (auto contains = access.cast<const c::MapContainsKey>(expression)) {
        if (!contains->resolved() || !contains->check_input_data_types().is_success())
            throw std::invalid_argument("MapContainsKey requires identical prepared MAP/key types");
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(contains->left()));
        auto keys = bind_native_scalar(connection_, "main", "map_keys", std::move(arguments));
        auto key = compile_child(contains->right());
        result = bind_native_array_search(connection_, NativeArraySearchKind::Contains, std::move(keys), std::move(key), scope.slot_types());
    } else if (auto keys = access.cast<const c::MapKeys>(expression)) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(keys->child()));
        result = bind_native_scalar(connection_, "main", "map_keys", std::move(arguments));
    } else if (auto values = access.cast<const c::MapValues>(expression)) {
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(values->child()));
        result = bind_native_scalar(connection_, "main", "map_values", std::move(arguments));
    } else if (auto size = access.cast<const c::Size>(expression)) {
        const auto check = size->check_input_data_types();
        if (check.is_failure()) throw std::invalid_argument(check.message);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(size->child()));
        result = bind_native_scalar(connection_, "main", "cardinality", std::move(arguments));
        result = bind_native_cast(connection_, std::move(result), d::LogicalType::INTEGER);
    } else if (auto named = access.cast<const c::CreateNamedStruct>(expression)) {
        std::vector<std::string> names;
        for (const auto &name : named->names()) names.push_back(*name);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        for (const auto &value : named->val_exprs()) arguments.push_back(compile_child(value));
        result = bind_native_struct(connection_, names, std::move(arguments));
    } else if (dynamic_cast<const c::And *>(expression.operator->()) || dynamic_cast<const c::Or *>(expression.operator->())) {
        result = d::make_uniq<d::BoundConjunctionExpression>(dynamic_cast<const c::And *>(expression.operator->()) ?
            d::ExpressionType::CONJUNCTION_AND : d::ExpressionType::CONJUNCTION_OR,
            compile_child(expression->children()[0]),compile_child(expression->children()[1]));
    } else if (auto in_set = access.cast<const c::InSet>(expression)) {
        const auto rebound = bind_in_set(in_set);
        if (!(rebound->native_binding() == in_set->native_binding())) throw std::invalid_argument("InSet native binding changed after analysis");
        d::vector<d::unique_ptr<d::Expression>> children;
        children.push_back(compile_child(in_set->child()));
        for (const auto &value : in_set->hset()) children.push_back(d::make_uniq<d::BoundConstantExpression>(value));
        result = bind_native_in(connection_, std::move(children));
    } else if (auto in = access.cast<const c::In>(expression)) {
        const auto rebound = bind_in(in);
        if (!(rebound->native_binding() == in->native_binding())) throw std::invalid_argument("In native binding changed after analysis");
        d::vector<d::unique_ptr<d::Expression>> children;
        // Compile all descriptions even for an empty list or an unreachable
        // candidate; this validates bindings without evaluating query values.
        for (const auto &child : in->children()) children.push_back(compile_child(child));
        const auto facts = *rebound->native_binding();
        bool eager_safe = facts.consistent && !facts.volatile_expression && !facts.can_throw;
        for (size_t i = 1; i < children.size(); ++i)
            eager_safe = eager_safe && children[i]->IsConsistent() && !children[i]->IsVolatile() && !children[i]->CanThrow();
        if (in->list().empty() || eager_safe) {
            // Total, pure candidates have no observable skipped work. Keep the
            // native IN operator, including its normal optimizer/hash lowering.
            result = bind_native_in(connection_, std::move(children));
        } else {
            // Spark predicates.scala In evaluates value once, then reaches each
            // candidate in order until a match; NULL value skips the whole list.
            // Only native CASE/invoke/IN compute values. Scope captures below
            // are references to existing inputs, never eager candidate results.
            const auto type = in->value()->data_type();
            auto value = std::move(children[0]);
            CompilationScope value_scope;
            value_scope.parent = &scope;
            value_scope.slots = {type};
            d::vector<d::unique_ptr<d::Expression>> candidates;
            for (const auto &candidate : in->list()) candidates.push_back(compile_bound(candidate, value_scope));
            d::unique_ptr<d::Expression> remaining = d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(false));
            for (size_t i = candidates.size(); i > 0; --i) {
                d::vector<d::unique_ptr<d::Expression>> pair;
                pair.push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
                pair.push_back(std::move(candidates[i - 1]));
                auto matched = bind_native_in(connection_, std::move(pair));
                // The continuation executes inside [match, outer slots...].
                // Native iterators leave nested lambda-local references alone.
                d::ExpressionIterator::VisitExpressionMutable<d::BoundReferenceExpression>(remaining, [&](auto &reference, auto &node) {
                    if (reference.Index() >= value_scope.slots.size() ||
                            !reference.GetReturnType().EqualsIncludingCollation(value_scope.slots[reference.Index()]))
                        throw std::logic_error("ordered IN continuation input layout differs");
                    node = d::make_uniq<d::BoundReferenceExpression>(reference.GetReturnType(), reference.Index() + 1);
                });
                auto match_slot = [] { return d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::BOOLEAN, 0); };
                auto otherwise = d::make_uniq<d::BoundConjunctionExpression>(d::ExpressionType::CONJUNCTION_OR,
                    match_slot(), std::move(remaining));
                auto body = d::make_uniq<d::BoundCaseExpression>(match_slot(),
                    d::make_uniq<d::BoundConstantExpression>(d::Value::BOOLEAN(true)), std::move(otherwise));
                d::vector<d::unique_ptr<d::Expression>> captures;
                for (size_t slot = 0; slot < value_scope.slots.size(); ++slot)
                    captures.push_back(d::make_uniq<d::BoundReferenceExpression>(value_scope.slots[slot], slot));
                remaining = bind_native_lambda_invoke(connection_, std::move(matched), std::move(body), std::move(captures));
            }
            auto is_null = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NULL, d::LogicalType::BOOLEAN);
            is_null->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
            auto body = d::make_uniq<d::BoundCaseExpression>(std::move(is_null),
                d::make_uniq<d::BoundConstantExpression>(d::Value(d::LogicalType::BOOLEAN)), std::move(remaining));
            result = bind_native_lambda_invoke(connection_, std::move(value), std::move(body), std::move(value_scope.native_captures));
            if ((preserve_checked_arithmetic_ || scope.boolean_context()) && result->CanThrow())
                result = d::ExpressionBarrier::Wrap(std::move(result));
        }
    } else if (auto negation = access.cast<const c::Not>(expression)) {
        auto native = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_NOT,d::LogicalType::BOOLEAN);
        native->GetChildrenMutable().push_back(compile_child(negation->child()));
        result = std::move(native);
    } else if (auto empty = access.cast<const c::Empty2Null>(expression)) {
        const auto type = empty->data_type();
        if (type.id() != d::LogicalTypeId::VARCHAR)
            throw std::invalid_argument("Empty2Null requires an analyzed STRING child");
        auto child = compile_child(empty->child());
        if (!child->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Empty2Null native child type differs from its analyzed type");
        // Spark stringExpressions.scala:3663-3681 checks UTF8String.numBytes,
        // independent of collation. DuckDB strlen checks string_t::GetSize();
        // comparing strings to '' would incorrectly involve trim collations.
        // Invoke evaluates the child once, then CASE references that value.
        auto input = [&] { return d::make_uniq<d::BoundReferenceExpression>(type,0); };
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(input());
        auto length = bind_native_scalar(connection_,"main","strlen",std::move(arguments));
        auto condition = d::BoundComparisonExpression::Create(d::ExpressionType::COMPARE_EQUAL,std::move(length),
            d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(0)));
        auto body = d::make_uniq<d::BoundCaseExpression>(std::move(condition),d::make_uniq<d::BoundConstantExpression>(d::Value(type)),input());
        auto lambda = d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA,d::LogicalType::LAMBDA,std::move(body),1);
        d::vector<d::unique_ptr<d::Expression>> invoke;
        invoke.push_back(std::move(lambda));invoke.push_back(std::move(child));
        result = bind_native_scalar(connection_,"main","invoke",std::move(invoke));
        if (!result->GetReturnType().EqualsIncludingCollation(type))
            throw std::invalid_argument("Empty2Null native binding changed the output type");
    } else if (auto comparison = access.cast<const c::BinaryComparison>(expression)) {
        auto rebound = bind_comparison(comparison);
        if (!(rebound->native_binding() == comparison->native_binding())) throw std::invalid_argument("Native comparison properties changed since analysis");
        result = bind_native_comparison(connection_,compile_child(comparison->left()),compile_child(comparison->right()),comparison_operation(*comparison));
    } else if (auto cast = access.cast<const c::Cast>(expression)) {
        // Recheck the type-only facts in the consuming context. Complete
        // environment/function identity is a separate pre-production contract.
        auto rebound = bind_cast(cast);
        if (!(rebound->native_binding() == cast->native_binding()))
            throw std::invalid_argument("Native cast properties changed since analysis");
        result = bind_native_cast(connection_, compile_child(cast->child()), cast->data_type(), cast->is_try_cast());
    } else {
        return std::nullopt;
    }
    return CompileMatch(std::move(result));
}

CatalystExpressionCompiler::CompileMatch CatalystExpressionCompiler::compile_collection_and_conditional(
        const c::Expression::Ptr &expression, CompilationScope &scope) const {
    auto access = execution::CurrentAccess::get();
    const auto compile_child = [&](const c::Expression::Ptr &child) { return compile_bound(child, scope); };
    d::unique_ptr<d::Expression> result;
    if (auto element = access.cast<const c::ElementAt>(expression)) {
        auto collection = compile_child(element->left());
        auto extraction = compile_child(element->right());
        result = bind_native_element_at(connection_, *element, std::move(collection), std::move(extraction), scope.slot_types());
    } else if (auto sort = access.cast<const c::SortArray>(expression)) {
        if (!sort->resolved() || !sort->check_input_data_types().is_success())
            throw std::invalid_argument("SortArray requires an orderable array and foldable BOOLEAN direction");
        auto array = compile_child(sort->left());
        auto ascending = compile_child(sort->right());
        result = bind_native_sort_array(connection_, std::move(array), std::move(ascending), scope.slot_types());
    } else if (auto compact = access.cast<const c::ArrayCompact>(expression)) {
        if (!compact->resolved() || !compact->check_input_data_types().is_success())
            throw std::invalid_argument("ArrayCompact requires a prepared array");
        result = bind_native_array_compact(connection_, compile_child(compact->child()));
    } else if (auto insert = access.cast<const c::ArrayInsert>(expression)) {
        if (!insert->resolved() || !insert->check_input_data_types().is_success())
            throw std::invalid_argument("ArrayInsert requires prepared array/INTEGER/item types");
        auto array = compile_child(insert->first());
        auto position = compile_child(insert->second());
        auto item = compile_child(insert->third());
        result = bind_native_array_insert(connection_, std::move(array), std::move(position), std::move(item),
            scope.slot_types());
    } else if (access.cast<const c::ArrayAppend>(expression) || access.cast<const c::ArrayPrepend>(expression)) {
        if (!expression->resolved() || !expression->check_input_data_types().is_success())
            throw std::invalid_argument("array append/prepend requires prepared array/item types");
        const auto append = access.cast<const c::ArrayAppend>(expression);
        auto array = compile_child(expression->children()[0]);
        auto position = d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(append ? -1 : 1));
        auto item = compile_child(expression->children()[1]);
        result = bind_native_array_insert(connection_, std::move(array), std::move(position), std::move(item),
            scope.slot_types());
    } else if (access.cast<const c::ArrayDistinct>(expression) || access.cast<const c::ArrayUnion>(expression) ||
            access.cast<const c::ArrayIntersect>(expression) || access.cast<const c::ArrayExcept>(expression)) {
        if (!expression->resolved() || !expression->check_input_data_types().is_success())
            throw std::invalid_argument("array set operation requires identical prepared orderable element types");
        const auto children = expression->children();
        const auto kind = access.cast<const c::ArrayDistinct>(expression) ? NativeArraySetKind::Distinct :
            access.cast<const c::ArrayUnion>(expression) ? NativeArraySetKind::Union :
            access.cast<const c::ArrayIntersect>(expression) ? NativeArraySetKind::Intersect : NativeArraySetKind::Except;
        auto array = compile_child(children[0]);
        auto other = children.size() == 2 ? compile_child(children[1]) : d::unique_ptr<d::Expression>{};
        result = bind_native_array_set(connection_, kind, std::move(array), std::move(other), scope.slot_types());
    } else if (access.cast<const c::ArrayMin>(expression) || access.cast<const c::ArrayMax>(expression)) {
        if (!expression->resolved() || !expression->check_input_data_types().is_success())
            throw std::invalid_argument("array extremum requires a prepared array with orderable elements");
        result = bind_native_array_extremum(connection_, compile_child(expression->children()[0]),
            bool(access.cast<const c::ArrayMax>(expression)));
    } else if (auto join = access.cast<const c::ArrayJoin>(expression)) {
        if (!join->resolved() || !join->check_input_data_types().is_success())
            throw std::invalid_argument("ArrayJoin requires prepared string array and controls");
        auto array = compile_child(join->array());
        auto delimiter = compile_child(join->delimiter());
        auto replacement = join->null_replacement() ? compile_child(join->null_replacement()) : d::unique_ptr<d::Expression>{};
        result = bind_native_array_join(connection_, std::move(array), std::move(delimiter), std::move(replacement), scope.slot_types());
    } else if (auto repeat = access.cast<const c::ArrayRepeat>(expression)) {
        if (!repeat->resolved() || !repeat->check_input_data_types().is_success())
            throw std::invalid_argument("ArrayRepeat requires an element and prepared INTEGER count");
        auto count = compile_child(repeat->right());
        auto element = compile_child(repeat->left());
        result = bind_native_array_repeat(connection_, std::move(element), std::move(count), scope.slot_types());
    } else if (auto slice = access.cast<const c::Slice>(expression)) {
        if (!slice->resolved() || !slice->check_input_data_types().is_success())
            throw std::invalid_argument("Slice requires prepared array/INTEGER/INTEGER operands");
        auto array = compile_child(slice->x());
        auto start = compile_child(slice->start());
        auto length = compile_child(slice->length());
        result = bind_native_slice(connection_, std::move(array), std::move(start), std::move(length), scope.slot_types());
    } else if (auto reverse = access.cast<const c::Reverse>(expression)) {
        if(!reverse->resolved())throw std::invalid_argument("Reverse requires prepared operand types");
        if(reverse->function()) {
            if(!reverse->binding_matches_input() || !is_native_reverse_function(*reverse->function()))
                throw std::invalid_argument("Reverse requires its qualified native definition");
            std::vector<d::unique_ptr<d::Expression>> arguments;
            arguments.push_back(compile_child(reverse->child()));
            result = compile_native_reverse_function(connection_, *reverse->function(), std::move(arguments));
        } else result=bind_native_reverse(connection_,compile_child(reverse->child()));
    } else if (auto flatten = access.cast<const c::Flatten>(expression)) {
        if(!flatten->resolved())throw std::invalid_argument("Flatten requires prepared operand types");
        result=bind_native_flatten(connection_,compile_child(flatten->child()));
    } else if (access.cast<const c::ArrayContains>(expression) || access.cast<const c::ArrayPosition>(expression) ||
            access.cast<const c::ArraysOverlap>(expression) || access.cast<const c::ArrayRemove>(expression)) {
        if (!expression->resolved() || !expression->check_input_data_types().is_success())
            throw std::invalid_argument("array search requires prepared identical element/value types");
        const auto operands = expression->children();
        auto array = compile_child(operands[0]);
        auto value = compile_child(operands[1]);
        const auto kind = access.cast<const c::ArrayPosition>(expression) ? NativeArraySearchKind::Position :
            access.cast<const c::ArraysOverlap>(expression) ? NativeArraySearchKind::Overlap :
            access.cast<const c::ArrayRemove>(expression) ? NativeArraySearchKind::Remove : NativeArraySearchKind::Contains;
        result = bind_native_array_search(connection_, kind,
            std::move(array), std::move(value), scope.slot_types());
    } else if (auto item = access.cast<const c::GetArrayItem>(expression)) {
        auto child = compile_child(item->child());
        auto ordinal = compile_child(item->ordinal());
        result = bind_native_array_item(connection_, std::move(child), std::move(ordinal),
            scope.slot_types(), item->fail_on_error());
    } else if (auto map = access.cast<const c::GetMapValue>(expression)) {
        // GetMapValue and MAP ElementAt share source NULL/missing-key
        // semantics. Reuse the existing scoped adapter so a NULL map skips a
        // failing or volatile key expression instead of evaluating both eagerly.
        auto collection = compile_child(map->child());
        auto key = compile_child(map->key());
        const auto lookup = c::NodeFactory<c::ElementAt>::make(access, map->child(), map->key(),
            c::PlanningBorrow<const c::Literal>{}, false);
        result = bind_native_element_at(connection_, *lookup, std::move(collection), std::move(key), scope.slot_types());
    } else if (auto field = access.cast<const c::GetArrayStructFields>(expression)) {
        const auto input_type = field->child()->data_type();
        if (input_type.id() != d::LogicalTypeId::LIST && input_type.id() != d::LogicalTypeId::ARRAY)
            throw std::invalid_argument("GetArrayStructFields requires a native LIST/ARRAY child");
        const auto element_type = input_type.id() == d::LogicalTypeId::LIST ? d::ListType::GetChildType(input_type) : d::ArrayType::GetChildType(input_type);
        if (!d::StructType::IsStruct(element_type)) throw std::invalid_argument("GetArrayStructFields requires STRUCT/TUPLE elements");
        const auto count = d::StructType::GetChildCount(element_type);
        if (field->ordinal() < 0 || static_cast<d::idx_t>(field->ordinal()) >= count)
            throw std::invalid_argument("GetArrayStructFields ordinal outside element schema");
        if (field->num_fields() < 0 || static_cast<d::idx_t>(field->num_fields()) != count)
            throw std::invalid_argument("GetArrayStructFields numFields differs from element schema");
        if (!field->field().data_type.EqualsIncludingCollation(d::StructType::GetChildType(element_type, field->ordinal())))
            throw std::invalid_argument("GetArrayStructFields field type differs from element schema");
        d::vector<d::unique_ptr<d::Expression>> body_arguments;
        body_arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(element_type, 0));
        body_arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(static_cast<int64_t>(field->ordinal()) + 1)));
        auto body = bind_native_scalar(connection_, "main", "struct_extract_at", std::move(body_arguments));
        auto lambda = d::make_uniq<d::BoundLambdaExpression>(d::ExpressionType::LAMBDA, d::LogicalType::LAMBDA, std::move(body), 1);
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(field->child()));
        arguments.push_back(std::move(lambda));
        result = bind_native_scalar(connection_, "main", "list_transform", std::move(arguments));
    } else if (auto field = access.cast<const c::GetStructField>(expression)) {
        // Spark ordinals are zero-based; DuckDB's native positional extractor is
        // one-based. Bind by ordinal, never by the diagnostic name override.
        const auto field_type = field->data_type();
        d::vector<d::unique_ptr<d::Expression>> arguments;
        arguments.push_back(compile_child(field->child()));
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::BIGINT(static_cast<int64_t>(field->ordinal()) + 1)));
        result = bind_native_scalar(connection_, "main", "struct_extract_at", std::move(arguments));
        // DuckDB's default NULL fold can skip the ordinal bind callback that
        // resolves ANY to the field type. Restore only that untyped NULL result;
        // native binding errors and the final exact type check remain intact.
        if (result->GetReturnType().id() == d::LogicalTypeId::SQLNULL &&
            result->GetExpressionClass() == d::ExpressionClass::BOUND_CONSTANT &&
            result->Cast<d::BoundConstantExpression>().GetValue().IsNull()) {
            result = d::make_uniq<d::BoundConstantExpression>(d::Value(field_type));
        }
    } else if (auto conditional = access.cast<const c::If>(expression)) {
        result = d::make_uniq<d::BoundCaseExpression>(compile_child(conditional->predicate()),
            compile_child(conditional->true_value()), compile_child(conditional->false_value()));
    } else if (auto conditional = access.cast<const c::CaseWhen>(expression)) {
        auto native = d::make_uniq<d::BoundCaseExpression>(conditional->data_type());
        for (const auto &branch : conditional->branches())
            native->CaseChecksMutable().push_back({compile_child(branch.first), compile_child(branch.second)});
        native->ElseMutable() = conditional->else_value() ? compile_child(conditional->else_value()) :
            d::make_uniq<d::BoundConstantExpression>(d::Value(conditional->data_type()));
        result = std::move(native);
    } else if (auto coalesce = access.cast<const c::Coalesce>(expression)) {
        auto native = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_COALESCE, coalesce->data_type());
        for (const auto &child : coalesce->children()) native->GetChildrenMutable().push_back(compile_child(child));
        result = std::move(native);
    } else {
        const auto *is_null = dynamic_cast<const c::IsNull *>(expression.operator->());
        const auto *is_not_null = dynamic_cast<const c::IsNotNull *>(expression.operator->());
        if (!is_null && !is_not_null) throw std::invalid_argument("Unsupported Catalyst expression in native compiler: " + expression->node_name());
        auto native = d::make_uniq<d::BoundOperatorExpression>(is_null ? d::ExpressionType::OPERATOR_IS_NULL : d::ExpressionType::OPERATOR_IS_NOT_NULL, d::LogicalType::BOOLEAN);
        native->GetChildrenMutable().push_back(compile_child(expression->children()[0]));
        result = std::move(native);
    }
    return CompileMatch(std::move(result));
}

std::optional<NativeScalarSelection> binding_detail::local_selection(d::Connection &connection,
        const c::Expression &expression) {
    const auto describe = [&](LocalOp op, bool chunked) {
        const auto &provider = local_provider(connection, op, chunked);
        auto selected = provider.scalar.selection(udf::lookup(local_ops, op).name);
        if (provider.chunked) selected.kernel = NativeScalarKernel::Expression;
        return selected;
    };
    if (const auto *node = dynamic_cast<const c::Base64 *>(&expression))
        return describe(LocalOp::Base64, node->chunk_base64());
    if (const auto *node = dynamic_cast<const c::Base64Encode *>(&expression))
        return describe(LocalOp::Base64, node->chunk_base64());
    if (dynamic_cast<const c::LastDay *>(&expression)) return describe(LocalOp::LastDay, false);
    if (dynamic_cast<const c::FindInSet *>(&expression)) {
        (void)set_provider(connection, expression.children().size());
        return NativeScalarSelection{set_ops[0].name, std::string("main.") + d::StringSplitFun::Name +
            "+main." + d::ListPositionFun::Name, NativeScalarKernel::Expression};
    }
    return {};
}
} // namespace lemo
