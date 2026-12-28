#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_type_coercion.hpp"
#include "../shared/native_query_expression.hpp"
#include "lemo/native_planning/catalyst_conversion_failure.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/duckdb/semantic.hpp"
#include "lemo/duckdb/binding_environment.hpp"
#include <duckdb/common/error_data.hpp>
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/catalyst_string_unary.hpp"
#include "lemo/native_planning/catalyst_case_conversion.hpp"
#include "lemo/native_planning/catalyst_concat.hpp"
#include "lemo/native_planning/catalyst_math.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/null_expressions.hpp"
#include "lemo/catalyst/expressions/scalar_subquery.hpp"
#include "lemo/catalyst/expressions/complex_type_creator.hpp"
#include "lemo/catalyst/expressions/collection_operations.hpp"
#include "lemo/catalyst/expressions/least.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/string_expressions.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/datetime_expressions.hpp"
#include "lemo/catalyst/expressions/bitwise_expressions.hpp"
#include "lemo/catalyst/expressions/math_expressions.hpp"
#include "lemo/catalyst/expressions/bound_attribute.hpp"
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include "lemo/catalyst/analysis/check_analysis.hpp"
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <limits>
namespace lemo {
namespace c = catalyst;
namespace d = duckdb;
namespace {
void require_qualified(const c::AnnotatedType &type) {
    if (!type.native_type.IsComplete() || type.native_type.HasAlias() || type.native_type.IsNested() || type.annotations)
        throw c::UnsupportedAnalysisPath("native implicit coercion nested/aliased/annotated type requires qualified provider");
}
std::vector<d::LogicalType> targets(const c::NativeInputType &requirement) {
    if (requirement.native_type()) return {*requirement.native_type()};
    std::vector<d::LogicalType> result;
    for (const auto &alternative : requirement.alternatives()) {
        auto values = targets(alternative);
        result.insert(result.end(), values.begin(), values.end());
    }
    if (result.empty()) throw c::UnsupportedAnalysisPath("native implicit coercion abstract family has no qualified concrete target");
    return result;
}
}
c::ImplicitTypeCoercion::NativeBindings native_implicit_type_coercion_bindings(c::PlanningOwnerAccess &access, NativePlanningConnection owner) {
    const std::tuple<c::QualifiedNative<NativePlanningConnection>> captures{c::qualify_native(std::move(owner))};
    c::CastSupport::CastFactory cast = c::CastSupport::CastFactory::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, c::Expression::Ptr child, d::LogicalType target) {
        auto &connection = *std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(c::NodeFactory<c::Cast>::make(access, std::move(child), std::move(target)));
    });
    c::ImplicitTypeCoercion::FindTightestCommonType common = c::ImplicitTypeCoercion::FindTightestCommonType::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, const c::AnnotatedType &left, const c::AnnotatedType &right) -> std::optional<c::AnnotatedType> {
        auto &connection = *std::get<0>(stored).get().get();
        require_qualified(left); require_qualified(right);
        std::optional<c::AnnotatedType> result;
        connection.context->RunFunctionInTransaction([&] {
            d::LogicalType type;
            if (!d::LogicalType::TryGetMaxLogicalType(*connection.context, left.native_type, right.native_type, type)) return;
            require_qualified(c::AnnotatedType(type));
            if (d::CastFunctionSet::ImplicitCastCost(*connection.context, left.native_type, type) < 0 ||
                d::CastFunctionSet::ImplicitCastCost(*connection.context, right.native_type, type) < 0) return;
            result.emplace(std::move(type));
        });
        return result;
    });
    c::ImplicitTypeCoercion::ImplicitCast implicit = c::ImplicitTypeCoercion::ImplicitCast::make(access, std::make_tuple(std::get<0>(captures), cast),
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>, c::CastSupport::CastFactory> &stored, const c::Expression::Ptr &input, const c::NativeInputType &requirement) -> std::optional<c::Expression::Ptr> {
        auto &connection = *std::get<0>(stored).get().get();
        const auto &cast = std::get<1>(stored);
        if (requirement.accepts_type(input->data_type())) return input;
        require_qualified(c::AnnotatedType(input->data_type(), input->type_annotations()));
        const auto candidates = targets(requirement);
        std::optional<d::LogicalType> target;
        auto best = std::numeric_limits<int64_t>::max();
        connection.context->RunFunctionInTransaction([&] {
            if (input->data_type().id() == d::LogicalTypeId::SQLNULL) {
                require_qualified(c::AnnotatedType(candidates.front()));
                if (d::CastFunctionSet::ImplicitCastCost(*connection.context, input->data_type(), candidates.front()) < 0)
                    throw c::UnsupportedAnalysisPath("native NULL cannot bind the declared default concrete target");
                target = candidates.front();
                return;
            }
            for (const auto &candidate : candidates) {
                require_qualified(c::AnnotatedType(candidate));
                const auto cost = d::CastFunctionSet::ImplicitCastCost(*connection.context, input->data_type(), candidate);
                if (cost >= 0 && cost < best) { best = cost; target = candidate; }
            }
        });
        if (!target) return {};
        return cast(input, *target);
    });
    c::ImplicitTypeCoercion::DefaultConcreteType concrete = c::ImplicitTypeCoercion::DefaultConcreteType::make(access, std::tuple<>{},
        [](c::PlanningOwnerAccess &access, const std::tuple<> &stored, const c::NativeInputType &requirement) {
        const auto candidates = targets(requirement);
        const c::AnnotatedType result(candidates.front());
        require_qualified(result);
        return result;
    });
    return {std::move(common), std::move(implicit), std::move(concrete), std::move(cast)};
}
namespace {
d::unique_ptr<d::Expression> coercion_binding_probe(d::Connection &connection, const c::Expression::Ptr &expression) {
    if (const auto *alias = dynamic_cast<const c::Alias *>(&*expression)) return coercion_binding_probe(connection, alias->child());
    if (const auto *positive = dynamic_cast<const c::UnaryPositive *>(&*expression)) return coercion_binding_probe(connection, positive->child());
    if (const auto *base64 = dynamic_cast<const c::Base64 *>(&*expression))
        return coercion_binding_probe(connection, base64->replacement());
    if (const auto *attempt = dynamic_cast<const c::TryArithmeticExpression *>(&*expression))
        return coercion_binding_probe(connection, attempt->replacement());
    if (const auto *attempt = dynamic_cast<const c::TryEval *>(&*expression)) {
        // TRY is a computed value, even when its child is a literal. Preserve
        // that binding class rather than exposing an INTEGER/STRING_LITERAL
        // to the conditional overload/type merge through an identity unwrap.
        auto native=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_TRY,attempt->data_type());
        native->GetChildrenMutable().push_back(d::make_uniq<d::BoundReferenceExpression>(attempt->data_type(),0));
        return native;
    }
    if(const auto *apply=dynamic_cast<const c::ApplyFunctionExpression *>(&*expression);apply && is_native_trunc_function(*apply->function())) {
        qualify_native_trunc_application(connection,*apply);
        return d::make_uniq<d::BoundReferenceExpression>(apply->data_type(),0);
    }
    const auto type = expression->data_type();
    if (dynamic_cast<const c::OuterReference *>(&*expression) || dynamic_cast<const c::ScalarSubquery *>(&*expression)) {
        if (!expression->resolved()) throw c::UnsupportedAnalysisPath("native conditional reference probe requires a resolved bound reference");
        return d::make_uniq<d::BoundReferenceExpression>(type, 0);
    }
    if (const auto *literal = dynamic_cast<const c::Literal *>(&*expression)) {
        return d::make_uniq<d::BoundConstantExpression>(literal->value());
    }
    if(const auto *round=dynamic_cast<const c::RoundBase *>(&*expression)) {
        (void)restore_native_round(connection,*round);
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *sign=dynamic_cast<const c::Signum *>(&*expression)) {
        (void)restore_native_unary_math(connection,*sign);
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *ascii=dynamic_cast<const c::Ascii *>(&*expression)) {
        // Qualify only the immutable definition over a type slot. Its real
        // input may be a not-yet-lowered scalar subquery or aggregate result.
        (void)restore_native_string_unary(connection,*ascii);
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *repeat=dynamic_cast<const c::StringRepeat *>(&*expression)) {
        if(!repeat->binding_matches_input() || !is_native_repeat_function(*repeat->function()))
            throw c::UnsupportedAnalysisPath("native conditional StringRepeat requires qualified provider");
        (void)restore_native_scalar_function(connection,*repeat->function());
        // Preserve a computed VARCHAR without compiling subquery/aggregate inputs.
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *instr=dynamic_cast<const c::StringInstr *>(&*expression)) {
        if(!instr->binding_matches_input() || !is_native_instr_function(*instr->function()))
            throw c::UnsupportedAnalysisPath("native conditional StringInstr requires qualified provider");
        (void)restore_native_scalar_function(connection,*instr->function());
        // Preserve a computed BIGINT without compiling subquery/aggregate inputs.
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *replace=dynamic_cast<const c::StringReplace *>(&*expression)) {
        if(!replace->binding_matches_input() || !is_native_replace_function(*replace->function()))
            throw c::UnsupportedAnalysisPath("native conditional StringReplace requires qualified provider");
        (void)restore_native_scalar_function(connection,*replace->function());
        // Preserve a computed VARCHAR without compiling subquery/aggregate inputs.
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *trim=dynamic_cast<const c::StringTrim *>(&*expression)) {
        if(!trim->binding_matches_input() || !is_native_trim_function(*trim->function()))
            throw c::UnsupportedAnalysisPath("native conditional StringTrim requires qualified provider");
        (void)restore_native_scalar_function(connection,*trim->function());
        // Preserve a computed VARCHAR without compiling subquery/aggregate inputs.
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *ltrim=dynamic_cast<const c::StringTrimLeft *>(&*expression)) {
        if(!ltrim->binding_matches_input() || !is_native_ltrim_function(*ltrim->function()))
            throw c::UnsupportedAnalysisPath("native conditional StringTrimLeft requires qualified provider");
        (void)restore_native_scalar_function(connection,*ltrim->function());
        // Preserve a computed VARCHAR without compiling subquery/aggregate inputs.
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *rtrim=dynamic_cast<const c::StringTrimRight *>(&*expression)) {
        if(!rtrim->binding_matches_input() || !is_native_rtrim_function(*rtrim->function()))
            throw c::UnsupportedAnalysisPath("native conditional StringTrimRight requires qualified provider");
        (void)restore_native_scalar_function(connection,*rtrim->function());
        // Preserve a computed VARCHAR without compiling subquery/aggregate inputs.
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *lpad=dynamic_cast<const c::StringLPad *>(&*expression)) {
        if(!lpad->binding_matches_input() || !is_native_lpad_function(*lpad->function()))
            throw c::UnsupportedAnalysisPath("native conditional StringLPad requires qualified provider");
        (void)restore_native_scalar_function(connection,*lpad->function());
        // Preserve a computed VARCHAR without compiling subquery/aggregate inputs.
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *rpad=dynamic_cast<const c::StringRPad *>(&*expression)) {
        if(!rpad->binding_matches_input() || !is_native_rpad_function(*rpad->function()))
            throw c::UnsupportedAnalysisPath("native conditional StringRPad requires qualified provider");
        (void)restore_native_scalar_function(connection,*rpad->function());
        // Preserve a computed VARCHAR without compiling subquery/aggregate inputs.
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *left=dynamic_cast<const c::Left *>(&*expression)) {
        if(!left->binding_matches_input() || !is_native_left_function(*left->function()))
            throw c::UnsupportedAnalysisPath("native conditional Left requires qualified provider");
        (void)restore_native_scalar_function(connection,*left->function());
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *right=dynamic_cast<const c::Right *>(&*expression)) {
        if(!right->binding_matches_input() || !is_native_right_function(*right->function()))
            throw c::UnsupportedAnalysisPath("native conditional Right requires qualified provider");
        (void)restore_native_scalar_function(connection,*right->function());
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *reverse=dynamic_cast<const c::Reverse *>(&*expression); reverse && reverse->function()) {
        if(!reverse->binding_matches_input() || !is_native_reverse_function(*reverse->function()))
            throw c::UnsupportedAnalysisPath("native conditional Reverse requires qualified provider");
        (void)restore_native_scalar_function(connection,*reverse->function());
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *concat=dynamic_cast<const c::ConcatWs *>(&*expression)) {
        if(!concat->binding_matches_input() || !is_native_concat_ws_function(*concat->function()))
            throw c::UnsupportedAnalysisPath("native conditional ConcatWs requires qualified provider");
        (void)restore_native_scalar_function(connection,*concat->function());
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if(const auto *extract=dynamic_cast<const c::Extract *>(&*expression))
        return coercion_binding_probe(connection,extract->replacement());
    if(const auto *chr=dynamic_cast<const c::Chr *>(&*expression)) {
        (void)restore_native_string_unary(connection,*chr);
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if (dynamic_cast<const c::Base64Encode *>(&*expression) || dynamic_cast<const c::FindInSet *>(&*expression) ||
        dynamic_cast<const c::ArrayAggregate *>(&*expression) || dynamic_cast<const c::ArrayContains *>(&*expression) ||
        dynamic_cast<const c::MapFromEntries *>(&*expression) || dynamic_cast<const c::MapEntries *>(&*expression) || dynamic_cast<const c::MapContainsKey *>(&*expression) ||
        dynamic_cast<const c::SortArray *>(&*expression) || dynamic_cast<const c::ArrayCompact *>(&*expression) ||
        dynamic_cast<const c::ArrayInsert *>(&*expression) || dynamic_cast<const c::ArrayAppend *>(&*expression) ||
        dynamic_cast<const c::ArrayPrepend *>(&*expression) || dynamic_cast<const c::ArrayDistinct *>(&*expression) || dynamic_cast<const c::ArrayUnion *>(&*expression) ||
        dynamic_cast<const c::ArrayIntersect *>(&*expression) || dynamic_cast<const c::ArrayExcept *>(&*expression) ||
        dynamic_cast<const c::ArrayMin *>(&*expression) || dynamic_cast<const c::ArrayMax *>(&*expression) ||
        dynamic_cast<const c::ArrayJoin *>(&*expression) || dynamic_cast<const c::ArrayRemove *>(&*expression) || dynamic_cast<const c::ArrayRepeat *>(&*expression) || dynamic_cast<const c::Slice *>(&*expression) || dynamic_cast<const c::Reverse *>(&*expression) || dynamic_cast<const c::Flatten *>(&*expression) ||
        dynamic_cast<const c::ArrayPosition *>(&*expression) || dynamic_cast<const c::ArraysOverlap *>(&*expression) ||
        dynamic_cast<const c::GetDateField *>(&*expression) ||
        dynamic_cast<const c::DateDiff *>(&*expression) || dynamic_cast<const c::BitwiseNot *>(&*expression) ||
        dynamic_cast<const c::BitwiseCount *>(&*expression) || dynamic_cast<const c::BitwiseGet *>(&*expression) ||
        dynamic_cast<const c::BitShiftOperation *>(&*expression)) {
        if(!expression->resolved())throw c::UnsupportedAnalysisPath("native scalar binding probe requires a resolved intrinsic");
        // Their compiler paths always return native invoke functions over
        // value slots, even for literal/NULL inputs. GetExpressionReturnType
        // therefore sees a computed type, not STRING/INTEGER_LITERAL. Do not
        // compile or evaluate user arguments/lambda bodies just to merge types.
        return d::make_uniq<d::BoundReferenceExpression>(type,0);
    }
    if (!type.IsIntegral() && type.id() != d::LogicalTypeId::VARCHAR) return d::make_uniq<d::BoundReferenceExpression>(type, 0);
    if (dynamic_cast<const c::AttributeReference *>(&*expression) || dynamic_cast<const c::BoundReference *>(&*expression) ||
        dynamic_cast<const c::If *>(&*expression) || dynamic_cast<const c::CaseWhen *>(&*expression) || dynamic_cast<const c::Coalesce *>(&*expression) || dynamic_cast<const c::NullIf *>(&*expression) || dynamic_cast<const c::Least *>(&*expression) || dynamic_cast<const c::Greatest *>(&*expression)) return d::make_uniq<d::BoundReferenceExpression>(type, 0);
    // AddCastExpressionInternal compares the native binding type, not merely
    // the computational type. An integral/string constant cast therefore
    // remains a cast function; never unwrap it using type-only identity facts.
    if (dynamic_cast<const c::Cast *>(&*expression)) return d::make_uniq<d::BoundReferenceExpression>(type, 0);
    d::unique_ptr<d::Expression> native;
    if (const auto *function = dynamic_cast<const c::ApplyFunctionExpression *>(&*expression)) native = restore_native_scalar_function(connection, *function->function());
    else if (const auto *concat = dynamic_cast<const c::Concat *>(&*expression))
        native = restore_native_concat(connection, *concat);
    else if (const auto *conversion = dynamic_cast<const c::CaseConversionExpression *>(&*expression))
        native = restore_native_case_conversion(connection, *conversion);
    else if (const auto *substring = dynamic_cast<const c::Substring *>(&*expression)) {
        if(!substring->binding_matches_input() || !is_native_substring_function(*substring->function()))
            throw c::UnsupportedAnalysisPath("native conditional Substring requires qualified provider");
        native=restore_native_scalar_function(connection,*substring->function());
    }
    else if (const auto *unary = dynamic_cast<const c::UnaryArithmeticExpression *>(&*expression)) native = restore_native_unary_arithmetic(connection, *unary);
    else if (const auto *binary = dynamic_cast<const c::BinaryArithmetic *>(&*expression)) native = restore_native_binary_arithmetic(connection, *binary);
    else throw c::UnsupportedAnalysisPath("native conditional literal-sensitive binding probe requires qualified provider");
    if (const auto *reference = dynamic_cast<const d::BoundReferenceExpression *>(native.get())) {
        if (reference->Index() >= expression->children().size()) throw std::logic_error("native conditional binding probe slot is invalid");
        return coercion_binding_probe(connection, expression->children()[reference->Index()]);
    }
    return native;
}
d::LogicalType conditional_binding_type(d::Connection &connection, const c::Expression::Ptr &expression) {
    auto probe = coercion_binding_probe(connection, expression);
    return d::ExpressionBinder::GetExpressionReturnType(*probe);
}
}
c::AnnotatedType bind_pg_common_operand_type(d::Connection &connection, const BoundExpression &call,
        const c::Expression::Children &values) {
    d::vector<d::unique_ptr<d::Expression>> probes;
    for (const auto &value : values) {
        const auto &type = value->data_type();
        require_qualified(c::AnnotatedType(type, value->type_annotations()));
        if (type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty())
            throw c::UnsupportedAnalysisPath("native common operand collation requires qualified provider");
        probes.push_back(coercion_binding_probe(connection, value));
    }
    const c::AnnotatedType target(native_query_detail::bind_common_operand_type(connection, call, probes));
    require_qualified(target);
    return target;
}

bool can_implicitly_cast_native_operand(d::Connection &connection,const c::Expression::Ptr &expression,
        const d::LogicalType &target) {
    require_qualified(c::AnnotatedType(expression->data_type(),expression->type_annotations()));
    require_qualified(c::AnnotatedType(target));
    const auto *literal = dynamic_cast<const c::Literal *>(expression.operator->());
    const auto source = literal && literal->data_type().IsIntegral() && !literal->value().IsNull() &&
            binding_dialect(connection) == SqlDialect::Postgres
        ? native_query_detail::bind_literal_type(connection, literal->value())
        : conditional_binding_type(connection, expression);
    bool accepted=false;
    connection.context->RunFunctionInTransaction([&] {
        accepted=d::CastFunctionSet::ImplicitCastCost(*connection.context,source,target)>=0;
    });
    return accepted;
}
std::optional<c::AnnotatedType> find_native_conditional_common_type(d::Connection &connection,
        const c::Expression::Children &values, bool has_else) {
    if (values.empty()) throw std::invalid_argument("native conditional merge requires inputs");
    std::vector<d::LogicalType> binding_types;
    for (const auto &value : values) {
        const auto type = value->data_type();
        require_qualified(c::AnnotatedType(type, value->type_annotations()));
        if (type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty())
            throw c::UnsupportedAnalysisPath("native conditional collation requires qualified provider");
        binding_types.push_back(conditional_binding_type(connection, value));
    }
    std::optional<c::AnnotatedType> result;
    connection.context->RunFunctionInTransaction([&] {
        auto target = has_else ? binding_types.back() : d::LogicalType::SQLNULL;
        const auto count = binding_types.size() - (has_else ? 1 : 0);
        for (size_t i = 0; i < count; ++i) {
            if (!d::LogicalType::TryGetMaxLogicalType(*connection.context, target, binding_types[i], target)) return;
        }
        target = d::LogicalType::NormalizeType(target);
        require_qualified(c::AnnotatedType(target));
        result.emplace(std::move(target));
    });
    return result;
}
c::ConditionalTypeCoercionBindings native_conditional_type_coercion_bindings(c::PlanningOwnerAccess &access, NativePlanningConnection owner, c::PlanningFieldNameEquality names_equal) {
    const std::tuple<c::QualifiedNative<NativePlanningConnection>> captures{c::qualify_native(std::move(owner))};
    c::ConditionalTypeCoercionBindings::FindWiderCommonType common = c::ConditionalTypeCoercionBindings::FindWiderCommonType::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, const c::Expression::Children &values, bool has_else) -> std::optional<c::AnnotatedType> {
        auto &connection = *std::get<0>(stored).get().get();
        return find_native_conditional_common_type(connection, values, has_else);
    });
    c::ConditionalTypeCoercionBindings::FindWiderTypeForTwo two = c::ConditionalTypeCoercionBindings::FindWiderTypeForTwo::make(access, std::make_tuple(common),
        [](c::PlanningOwnerAccess &access, const std::tuple<c::ConditionalTypeCoercionBindings::FindWiderCommonType> &stored, const c::Expression::Ptr &left, const c::Expression::Ptr &right) {
        const auto &common = std::get<0>(stored);
        return common({left, right}, true);
    });
    c::CastSupport::CastFactory cast = c::CastSupport::CastFactory::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, c::Expression::Ptr child, d::LogicalType target) {
        auto &connection = *std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(c::NodeFactory<c::Cast>::make(access, std::move(child), std::move(target)));
    });
    return {std::move(two), std::move(common), std::move(cast), std::move(names_equal)};
}
namespace {
d::LogicalType native_in_binding_probe(d::Connection &connection, const c::Expression::Ptr &expression) {
        const auto type = expression->data_type();
        require_qualified(c::AnnotatedType(type, expression->type_annotations()));
        if (type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty())
            throw c::UnsupportedAnalysisPath("native IN collation requires qualified provider");
        return conditional_binding_type(connection, expression);
    }
}
std::optional<c::AnnotatedType> find_native_in_common_type(d::Connection &connection,
    const c::Expression::Children &values) {
    if (values.empty()) throw std::invalid_argument("native IN common type requires operands");
    std::vector<d::LogicalType> types;
    for (const auto &value : values) types.push_back(native_in_binding_probe(connection, value));
    std::optional<c::AnnotatedType> result;
    connection.context->RunFunctionInTransaction([&] {
        auto target = types.front();
        for (size_t i = 1; i < types.size(); ++i) {
            if (!d::BoundComparisonExpression::TryBindComparison(*connection.context, target, types[i], target, d::ExpressionType::COMPARE_IN)) return;
        }
        target = d::LogicalType::NormalizeType(target);
        require_qualified(c::AnnotatedType(target));
        result.emplace(std::move(target));
    });
    return result;
}
c::InTypeCoercionBindings native_in_type_coercion_bindings(c::PlanningOwnerAccess &access, NativePlanningConnection owner) {
    const std::tuple<c::QualifiedNative<NativePlanningConnection>> captures{c::qualify_native(std::move(owner))};
    c::InTypeCoercionBindings::FindWiderCommonType common = c::InTypeCoercionBindings::FindWiderCommonType::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, const c::Expression::Children &values) -> std::optional<c::AnnotatedType> {
        auto &connection = *std::get<0>(stored).get().get();
        return find_native_in_common_type(connection, values);
    });
    c::InTypeCoercionBindings::FindWiderTypeForTwo two = c::InTypeCoercionBindings::FindWiderTypeForTwo::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, const c::Expression::Ptr &left, const c::Expression::Ptr &right) -> std::optional<c::AnnotatedType> {
        auto &connection = *std::get<0>(stored).get().get();
        const auto left_type = native_in_binding_probe(connection, left), right_type = native_in_binding_probe(connection, right);
        const auto target = find_native_subquery_comparison_type(connection, left_type, right_type);
        if (!target) return {};
        const c::AnnotatedType result(d::LogicalType::NormalizeType(*target));
        require_qualified(result);
        return result;
    });
    c::CastSupport::CastFactory cast = c::CastSupport::CastFactory::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, c::Expression::Ptr child, d::LogicalType target) {
        auto &connection = *std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(c::NodeFactory<c::Cast>::make(access, std::move(child), std::move(target)));
    });
    return {std::move(two), std::move(common), std::move(cast)};
}
c::WindowFrameTypeCoercionBindings native_window_frame_type_coercion_bindings(c::PlanningOwnerAccess &access, NativePlanningConnection owner) {
    const std::tuple<c::QualifiedNative<NativePlanningConnection>> captures{c::qualify_native(std::move(owner))};
    c::WindowFrameTypeCoercionBindings::CanCast can_cast = c::WindowFrameTypeCoercionBindings::CanCast::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, const c::AnnotatedType &source, const c::AnnotatedType &target) -> std::optional<bool> {
        auto &connection = *std::get<0>(stored).get().get();
        require_qualified(source); require_qualified(target);
        std::optional<bool> result;
        connection.context->RunFunctionInTransaction([&] {
            auto &casts = d::CastFunctionSet::Get(*connection.context);
            // Custom providers can replace semantics: do not invoke an
            // unqualified callback or mistake its domain for a default cast.
            if (casts.CanOverrideDefaultCast(source.native_type, target.native_type)) return;
            d::GetCastFunctionInput input(connection.context.get());
            auto bound = casts.GetCastFunction(source.native_type, target.native_type, input);
            if (bound.IsNullCast()) { result = false; return; }
            // Only lossless integral widening has been qualified for this
            // boundary-to-order rewrite. Other valid casts remain unknown.
            if (source.native_type.IsIntegral() && target.native_type.IsIntegral() &&
                d::BoundCastExpression::CastIsInvertible(source.native_type, target.native_type)) result = true;
        });
        return result;
    });
    c::CastSupport::CastFactory cast = c::CastSupport::CastFactory::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, c::Expression::Ptr child, d::LogicalType target) {
        auto &connection = *std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(c::NodeFactory<c::Cast>::make(access, std::move(child), std::move(target)));
    });
    return {std::move(can_cast), std::move(cast)};
}
std::optional<c::AnnotatedType> find_native_function_argument_common_type(d::Connection &connection,
        const c::Expression &owner, const c::Expression::Children &values) {
    if (!dynamic_cast<const c::CreateArray *>(&owner) && !dynamic_cast<const c::CreateMap *>(&owner) &&
        !dynamic_cast<const c::Coalesce *>(&owner) && !dynamic_cast<const c::Least *>(&owner) && !dynamic_cast<const c::Greatest *>(&owner))
        throw c::UnsupportedAnalysisPath("native function argument operator context requires qualified provider");
    if (values.empty()) throw std::invalid_argument("native function argument common type requires values");
    std::vector<d::LogicalType> types;
    for (const auto &value:values) {
        require_qualified(c::AnnotatedType(value->data_type(),value->type_annotations()));
        if (value->data_type().id()==d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(value->data_type()).empty())
            throw c::UnsupportedAnalysisPath("native function argument collation requires qualified provider");
        types.push_back(conditional_binding_type(connection,value));
    }
    std::optional<c::AnnotatedType> result;
    connection.context->RunFunctionInTransaction([&]{
        auto target=types.front();
        const bool templated = dynamic_cast<const c::CreateArray *>(&owner) || dynamic_cast<const c::CreateMap *>(&owner);
        for (size_t i=1;i<types.size();++i) {
            // FunctionBinder::InferTemplateType skips equal candidates;
            // COALESCE, Least and Greatest instead consult the native merge each time.
            if (templated && target == types[i]) continue;
            if (!d::LogicalType::TryGetMaxLogicalType(*connection.context,target,types[i],target)) return;
        }
        target=d::LogicalType::NormalizeType(target);
        require_qualified(c::AnnotatedType(target));result.emplace(std::move(target));
    });
    return result;
}
c::FunctionArgumentTypeCoercionBindings native_function_argument_type_coercion_bindings(c::PlanningOwnerAccess &access, NativePlanningConnection owner, c::PlanningFieldNameEquality names_equal) {
    const std::tuple<c::QualifiedNative<NativePlanningConnection>> captures{c::qualify_native(std::move(owner))};
    c::FunctionArgumentTypeCoercionBindings::FindWiderType common = c::FunctionArgumentTypeCoercionBindings::FindWiderType::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, const c::Expression &owner, const c::Expression::Children &values) -> std::optional<c::AnnotatedType> {
        auto &connection = *std::get<0>(stored).get().get();
        return find_native_function_argument_common_type(connection, owner, values);
    });
    c::FunctionArgumentTypeCoercionBindings::FindWiderType without_string = c::FunctionArgumentTypeCoercionBindings::FindWiderType::make(access, std::make_tuple(common),
        [](c::PlanningOwnerAccess &access, const std::tuple<c::FunctionArgumentTypeCoercionBindings::FindWiderType> &stored, const c::Expression &owner, const c::Expression::Children &values) {
        const auto &common = std::get<0>(stored);
        if (!dynamic_cast<const c::Least *>(&owner) && !dynamic_cast<const c::Greatest *>(&owner)) throw std::logic_error("unexpected native no-string-promotion coercion owner");
        // Native Least/Greatest use their TryGetMaxLogicalType fold, without a Spark
        // string-promotion table. Its execution qualification is separate.
        return common(owner,values);
    });
    c::CastSupport::CastFactory cast = c::CastSupport::CastFactory::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, c::Expression::Ptr child,d::LogicalType target){
        auto &connection = *std::get<0>(stored).get().get();
        return CatalystExpressionCompiler(connection,c::AttributeSeq({})).bind_cast(c::NodeFactory<c::Cast>::make(access, std::move(child),std::move(target)));
    });
    return {std::move(common),std::move(without_string),std::move(cast),std::move(names_equal)};
}
c::ConcatTypeCoercion::ImplicitCast native_concat_type_coercion_cast(c::PlanningOwnerAccess &access, NativePlanningConnection owner) {
    const std::tuple<c::QualifiedNative<NativePlanningConnection>> captures{c::qualify_native(std::move(owner))};
    return c::ConcatTypeCoercion::ImplicitCast::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, const c::Expression::Ptr &child, const c::NativeInputType &target) -> std::optional<c::Expression::Ptr> {
        auto &connection = *std::get<0>(stored).get().get();
        if (!target.native_type() || *target.native_type() != d::LogicalType::VARCHAR)
            throw std::logic_error("native Concat coercion requires the string target");
        const auto source = child->data_type();
        // Native array CONCAT stays in its collection domain; it does not
        // stringify arrays through this scalar coercion service.
        if (source.id() == d::LogicalTypeId::LIST || source.id() == d::LogicalTypeId::ARRAY) return {};
        require_qualified(c::AnnotatedType(source, child->type_annotations()));
        if (source.id() == d::LogicalTypeId::VARCHAR) {
            if (!d::StringType::GetCollation(source).empty()) throw c::UnsupportedAnalysisPath("native Concat collation requires qualified provider");
            return child;
        }
        bool allowed = false;
        connection.context->RunFunctionInTransaction([&] {
            auto &casts = d::CastFunctionSet::Get(*connection.context);
            if (casts.CanOverrideDefaultCast(source, d::LogicalType::VARCHAR))
                throw c::UnsupportedAnalysisPath("native Concat custom cast requires qualified provider");
            // The fixed CONCAT type callback, unlike generic implicit-cast
            // costs, selects VARCHAR for scalar string-concatenation inputs.
            const auto prototype = d::ConcatFun::GetFunction();
            d::BoundScalarFunction bound(prototype);
            bound.GetArguments().resize(2, d::LogicalType::ANY);
            d::vector<d::unique_ptr<d::Expression>> slots;
            slots.push_back(d::make_uniq<d::BoundReferenceExpression>(source, 0));
            slots.push_back(d::make_uniq<d::BoundReferenceExpression>(d::LogicalType::VARCHAR, 1));
            d::vector<d::Identifier> names(2);
            d::ResolveScalarFunctionTypesInput input(*connection.context, bound, slots, names);
            prototype.GetResolveTypesCallback()(input);
            if (bound.GetReturnType() != d::LogicalType::VARCHAR || bound.GetArguments().size() != 2 ||
                bound.GetArguments()[0] != d::LogicalType::VARCHAR || bound.GetArguments()[1] != d::LogicalType::VARCHAR)
                throw c::UnsupportedAnalysisPath("native Concat string domain is not qualified");
            d::GetCastFunctionInput cast_input(connection.context.get());
            allowed = !casts.GetCastFunction(source, d::LogicalType::VARCHAR, cast_input).IsNullCast();
        });
        if (!allowed) return {};
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(c::NodeFactory<c::Cast>::make(access, child, d::LogicalType::VARCHAR));
    });
}
c::StringPromotionTypeCoercionBindings native_string_promotion_type_coercion_bindings(c::PlanningOwnerAccess &access, NativePlanningConnection owner, bool cast_datetime_to_string) {
    const std::tuple<c::QualifiedNative<NativePlanningConnection>> captures{c::qualify_native(std::move(owner))};
    c::StringPromotionTypeCoercionBindings::CommonType common = c::StringPromotionTypeCoercionBindings::CommonType::make(access, std::make_tuple(std::get<0>(captures), cast_datetime_to_string),
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>, bool> &stored, const c::PlanningBorrow<const c::BinaryComparison> &comparison) -> std::optional<c::AnnotatedType> {
        auto &connection = *std::get<0>(stored).get().get();
        const bool cast_datetime_to_string = std::get<1>(stored);
        if (!comparison) throw std::invalid_argument("native string promotion requires comparison context");
        const auto l = comparison->left()->data_type(), r = comparison->right()->data_type();
        const bool ls = l.id() == d::LogicalTypeId::VARCHAR, rs = r.id() == d::LogicalTypeId::VARCHAR;
        const auto instant = [](const d::LogicalType &t) { return t == d::LogicalType::TIMESTAMP_TZ; };
        const bool date_instant = (l == d::LogicalType::DATE && instant(r)) || (instant(l) && r == d::LogicalType::DATE);
        // Source eligibility precedes native target selection. In particular,
        // native numeric/numeric common types do not belong to PromoteStrings.
        if (!ls && !rs && !date_instant) return {};
        if (ls || rs) {
            const auto &other = ls ? r : l;
            if (other.IsNested() || other.id() == d::LogicalTypeId::INTERVAL) return {};
            const auto id = other.id();
            if (!other.IsNumeric() && id != d::LogicalTypeId::VARCHAR && id != d::LogicalTypeId::SQLNULL &&
                id != d::LogicalTypeId::BOOLEAN && id != d::LogicalTypeId::BLOB && id != d::LogicalTypeId::DATE &&
                id != d::LogicalTypeId::TIMESTAMP && id != d::LogicalTypeId::TIMESTAMP_TZ)
                throw c::UnsupportedAnalysisPath("native string promotion atomic type requires qualified provider");
            if (cast_datetime_to_string && (other == d::LogicalType::DATE || instant(other)))
                throw c::UnsupportedAnalysisPath("native string promotion legacy datetime-to-string policy is not qualified");
        }
        const c::AnnotatedType left(l, comparison->left()->type_annotations()), right(r, comparison->right()->type_annotations());
        require_qualified(left); require_qualified(right);
        for (const auto &type : {l, r})
            if (type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty())
                throw c::UnsupportedAnalysisPath("native string promotion collation requires qualified provider");
        d::ExpressionType operation;
        if (dynamic_cast<const c::EqualTo *>(&*comparison)) operation = d::ExpressionType::COMPARE_EQUAL;
        else if (dynamic_cast<const c::EqualNullSafe *>(&*comparison)) operation = d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
        else if (dynamic_cast<const c::LessThan *>(&*comparison)) operation = d::ExpressionType::COMPARE_LESSTHAN;
        else if (dynamic_cast<const c::LessThanOrEqual *>(&*comparison)) operation = d::ExpressionType::COMPARE_LESSTHANOREQUALTO;
        else if (dynamic_cast<const c::GreaterThan *>(&*comparison)) operation = d::ExpressionType::COMPARE_GREATERTHAN;
        else if (dynamic_cast<const c::GreaterThanOrEqual *>(&*comparison)) operation = d::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
        else throw c::UnsupportedAnalysisPath("native string promotion comparison class requires qualified provider");
        const auto lt = conditional_binding_type(connection, comparison->left());
        const auto rt = conditional_binding_type(connection, comparison->right());
        std::optional<c::AnnotatedType> result;
        connection.context->RunFunctionInTransaction([&] {
            if (!d::Settings::Get<d::DefaultCollationSetting>(*connection.context).empty())
                throw c::UnsupportedAnalysisPath("native string promotion session collation requires qualified provider");
            d::LogicalType target;
            if (!d::BoundComparisonExpression::TryBindComparison(*connection.context, lt, rt, target, operation)) return;
            target = d::LogicalType::NormalizeType(target);
            require_qualified(c::AnnotatedType(target));
            result.emplace(std::move(target));
        });
        return result;
    });
    c::CastSupport::CastFactory cast = c::CastSupport::CastFactory::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, c::Expression::Ptr child, d::LogicalType target) {
        auto &connection = *std::get<0>(stored).get().get();
        require_qualified(c::AnnotatedType(child->data_type(), child->type_annotations()));
        require_qualified(c::AnnotatedType(target));
        if (child->data_type().id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(child->data_type()).empty())
            throw c::UnsupportedAnalysisPath("native string promotion cast collation requires qualified provider");
        connection.context->RunFunctionInTransaction([&] {
            auto &casts = d::CastFunctionSet::Get(*connection.context);
            if (casts.CanOverrideDefaultCast(child->data_type(), target))
                throw c::UnsupportedAnalysisPath("native string promotion custom cast requires qualified provider");
        });
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(c::NodeFactory<c::Cast>::make(access, std::move(child), std::move(target)));
    });
    return {std::move(common), std::move(cast)};
}
namespace {
bool ansi_string_pair(const c::AnnotatedType &left, const c::AnnotatedType &right) {
    const auto &l = left.native_type, &r = right.native_type;
    const bool ls = l.id() == d::LogicalTypeId::VARCHAR, rs = r.id() == d::LogicalTypeId::VARCHAR;
    if (!ls && !rs) return false;
    const auto &other = ls ? r : l;
    if (other.IsNested() || other.id() == d::LogicalTypeId::INTERVAL) return false;
    const auto id = other.id();
    if (!other.IsNumeric() && id != d::LogicalTypeId::VARCHAR && id != d::LogicalTypeId::SQLNULL &&
        id != d::LogicalTypeId::BOOLEAN && id != d::LogicalTypeId::BLOB && id != d::LogicalTypeId::DATE &&
        id != d::LogicalTypeId::TIMESTAMP && id != d::LogicalTypeId::TIMESTAMP_TZ)
        throw c::UnsupportedAnalysisPath("native ANSI string atomic domain requires qualified provider");
    require_qualified(left); require_qualified(right);
    for (const auto &type : {l, r})
        if (type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty())
            throw c::UnsupportedAnalysisPath("native ANSI string collation requires qualified provider");
    return true;
}
void ansi_string_session(d::Connection &connection) {
    if (!d::Settings::Get<d::DefaultCollationSetting>(*connection.context).empty())
        throw c::UnsupportedAnalysisPath("native ANSI string session collation requires qualified provider");
}
}
c::AnsiStringPromotionTypeCoercionBindings native_ansi_string_promotion_type_coercion_bindings(c::PlanningOwnerAccess &access, NativePlanningConnection owner) {
    const std::tuple<c::QualifiedNative<NativePlanningConnection>> captures{c::qualify_native(std::move(owner))};
    auto ordinary = native_string_promotion_type_coercion_bindings(access, std::get<0>(captures).get());
    c::AnsiStringPromotionTypeCoercionBindings::WiderType wider = c::AnsiStringPromotionTypeCoercionBindings::WiderType::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, const c::AnnotatedType &left, const c::AnnotatedType &right) -> std::optional<c::AnnotatedType> {
        auto &connection = *std::get<0>(stored).get().get();
        if (!ansi_string_pair(left, right)) return {};
        std::optional<c::AnnotatedType> result;
        connection.context->RunFunctionInTransaction([&] {
            ansi_string_session(connection);
            d::LogicalType target;
            if (!d::LogicalType::TryGetMaxLogicalType(*connection.context, left.native_type, right.native_type, target)) return;
            target = d::LogicalType::NormalizeType(target);
            require_qualified(c::AnnotatedType(target));
            result.emplace(std::move(target));
        });
        return result;
    });
    c::AnsiStringPromotionTypeCoercionBindings::BinaryType binary = c::AnsiStringPromotionTypeCoercionBindings::BinaryType::make(access, std::make_tuple(std::get<0>(captures), ordinary.comparison_type),
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>, c::StringPromotionTypeCoercionBindings::CommonType> &stored, const c::PlanningBorrow<const c::BinaryOperator> &expression) -> std::optional<c::AnnotatedType> {
        auto &connection = *std::get<0>(stored).get().get();
        const auto &comparison_type = std::get<1>(stored);
        if (!expression) throw std::invalid_argument("native ANSI string binary context missing");
        if (!ansi_string_pair(c::AnnotatedType(expression->left()->data_type(), expression->left()->type_annotations()),
                              c::AnnotatedType(expression->right()->data_type(), expression->right()->type_annotations()))) return {};
        if (auto comparison = c::CurrentAccess::get().cast<const c::BinaryComparison>(expression)) return comparison_type(comparison);
        auto arithmetic = c::CurrentAccess::get().cast<const c::BinaryArithmetic>(expression);
        if (!arithmetic) throw c::UnsupportedAnalysisPath("native ANSI string BinaryOperator kind requires qualified provider");
        connection.context->RunFunctionInTransaction([&] { ansi_string_session(connection); });
        d::vector<d::unique_ptr<d::Expression>> probes;
        for (size_t i = 0; i < expression->children().size(); ++i) {
            auto probe = coercion_binding_probe(connection, expression->children()[i]);
            if (const auto *ref = dynamic_cast<const d::BoundReferenceExpression *>(probe.get()))
                probe = d::make_uniq<d::BoundReferenceExpression>(ref->GetReturnType(), i);
            probes.push_back(std::move(probe));
        }
        auto types = native_binary_arithmetic_input_types(connection, arithmetic->kind(), std::move(probes));
        if (!types) return {};
        if (types->size() != 2 || !((*types)[0] == (*types)[1]))
            throw c::UnsupportedAnalysisPath("native ANSI string heterogeneous arithmetic signature requires dedicated lowering");
        require_qualified((*types)[0]);
        return (*types)[0];
    });
    return {std::move(wider), std::move(binary), std::move(ordinary.cast)};
}
c::StringLiteralTypeCoercion::NativeBindings native_string_literal_type_coercion_bindings(c::PlanningOwnerAccess &access, NativePlanningConnection owner) {
    const std::tuple<c::QualifiedNative<NativePlanningConnection>> captures{c::qualify_native(std::move(owner))};
    auto cast = native_string_promotion_type_coercion_bindings(access, std::get<0>(captures).get()).cast;
    c::StringLiteralTypeCoercion::Evaluator evaluate = c::StringLiteralTypeCoercion::Evaluator::make(access, captures,
        [](c::PlanningOwnerAccess &access, const std::tuple<c::QualifiedNative<NativePlanningConnection>> &stored, const c::Expression::Ptr &expression, const std::string &function) {
        auto &connection = *std::get<0>(stored).get().get();
        // Compile and validate outside the conversion-error translation boundary.
        auto native = CatalystExpressionCompiler(connection, c::AttributeSeq({})).compile(expression);
        try {
            return evaluate_native_constant(connection, *native);
        } catch (const d::Exception &error) {
            if (d::ErrorData(error).Type() != d::ExceptionType::CONVERSION) throw;
            throw c::AnalysisException("SECOND_FUNCTION_ARGUMENT_NOT_INTEGER", "22023", {{"functionName", function}},
                expression->origin(), "The second argument of " + function + " function needs to be an integer.",
                capture_native_conversion_cause(access, std::current_exception()));
        }
    });
    return {std::move(cast), std::move(evaluate)};
}
} // namespace lemo
