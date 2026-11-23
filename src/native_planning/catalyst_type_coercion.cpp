#include "cspark/native_planning/catalyst_type_coercion.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/duckdb/semantic.hpp"
#include <duckdb/common/error_data.hpp>
#include "cspark/native_planning/catalyst_callable.hpp"
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include "cspark/catalyst/expressions/conditional_expressions.hpp"
#include "cspark/catalyst/expressions/coalesce.hpp"
#include "cspark/catalyst/expressions/complex_type_creator.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/least.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include "cspark/catalyst/expressions/bound_attribute.hpp"
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_comparison_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include <duckdb/function/cast/cast_function_set.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/function/scalar/string_functions.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <limits>
namespace cspark {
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
c::ImplicitTypeCoercion::NativeBindings native_implicit_type_coercion_bindings(d::Connection &connection) {
    c::CastSupport::CastFactory cast = [&connection](c::Expression::Ptr child, d::LogicalType target) {
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(std::make_shared<c::Cast>(std::move(child), std::move(target)));
    };
    c::ImplicitTypeCoercion::FindTightestCommonType common = [&connection](const c::AnnotatedType &left, const c::AnnotatedType &right) -> std::optional<c::AnnotatedType> {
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
    };
    c::ImplicitTypeCoercion::ImplicitCast implicit = [&connection, cast](const c::Expression::Ptr &input, const c::NativeInputType &requirement) -> std::optional<c::Expression::Ptr> {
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
    };
    c::ImplicitTypeCoercion::DefaultConcreteType concrete = [](const c::NativeInputType &requirement) {
        const auto candidates = targets(requirement);
        const c::AnnotatedType result(candidates.front());
        require_qualified(result);
        return result;
    };
    return {std::move(common), std::move(implicit), std::move(concrete), std::move(cast)};
}
namespace {
d::unique_ptr<d::Expression> coercion_binding_probe(d::Connection &connection, const c::Expression::Ptr &expression) {
    if (const auto *alias = dynamic_cast<const c::Alias *>(expression.get())) return coercion_binding_probe(connection, alias->child());
    if (const auto *positive = dynamic_cast<const c::UnaryPositive *>(expression.get())) return coercion_binding_probe(connection, positive->child());
    const auto type = expression->data_type();
    if (const auto *literal = dynamic_cast<const c::Literal *>(expression.get())) {
        return d::make_uniq<d::BoundConstantExpression>(literal->value());
    }
    if (!type.IsIntegral() && type.id() != d::LogicalTypeId::VARCHAR) return d::make_uniq<d::BoundReferenceExpression>(type, 0);
    if (dynamic_cast<const c::AttributeReference *>(expression.get()) || dynamic_cast<const c::BoundReference *>(expression.get()) ||
        dynamic_cast<const c::If *>(expression.get()) || dynamic_cast<const c::CaseWhen *>(expression.get()) || dynamic_cast<const c::Coalesce *>(expression.get())) return d::make_uniq<d::BoundReferenceExpression>(type, 0);
    // AddCastExpressionInternal compares the native binding type, not merely
    // the computational type. An integral/string constant cast therefore
    // remains a cast function; never unwrap it using type-only identity facts.
    if (dynamic_cast<const c::Cast *>(expression.get())) return d::make_uniq<d::BoundReferenceExpression>(type, 0);
    d::unique_ptr<d::Expression> native;
    if (const auto *function = dynamic_cast<const c::ApplyFunctionExpression *>(expression.get())) native = restore_native_scalar_function(connection, *function->function());
    else if (const auto *unary = dynamic_cast<const c::UnaryArithmeticExpression *>(expression.get())) native = restore_native_unary_arithmetic(connection, *unary);
    else if (const auto *binary = dynamic_cast<const c::BinaryArithmetic *>(expression.get())) native = restore_native_binary_arithmetic(connection, *binary);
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
c::ConditionalTypeCoercionBindings native_conditional_type_coercion_bindings(d::Connection &connection, c::FieldNameEquality names_equal) {
    auto common = [&connection](const c::Expression::Children &values, bool has_else) -> std::optional<c::AnnotatedType> {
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
    };
    c::ConditionalTypeCoercionBindings::FindWiderTypeForTwo two = [common](const c::Expression::Ptr &left, const c::Expression::Ptr &right) {
        return common({left, right}, true);
    };
    c::CastSupport::CastFactory cast = [&connection](c::Expression::Ptr child, d::LogicalType target) {
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(std::make_shared<c::Cast>(std::move(child), std::move(target)));
    };
    return {std::move(two), std::move(common), std::move(cast), std::move(names_equal)};
}
c::InTypeCoercionBindings native_in_type_coercion_bindings(d::Connection &connection) {
    const auto probe = [&connection](const c::Expression::Ptr &expression) {
        const auto type = expression->data_type();
        require_qualified(c::AnnotatedType(type, expression->type_annotations()));
        if (type.id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(type).empty())
            throw c::UnsupportedAnalysisPath("native IN collation requires qualified provider");
        return conditional_binding_type(connection, expression);
    };
    c::InTypeCoercionBindings::FindWiderCommonType common = [&connection, probe](const c::Expression::Children &values) -> std::optional<c::AnnotatedType> {
        if (values.empty()) throw std::invalid_argument("native IN common type requires operands");
        std::vector<d::LogicalType> types;
        for (const auto &value : values) types.push_back(probe(value));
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
    };
    c::InTypeCoercionBindings::FindWiderTypeForTwo two = [&connection, probe](const c::Expression::Ptr &left, const c::Expression::Ptr &right) -> std::optional<c::AnnotatedType> {
        const auto left_type = probe(left), right_type = probe(right);
        std::optional<c::AnnotatedType> result;
        connection.context->RunFunctionInTransaction([&] {
            d::LogicalType target;
            if (!d::LogicalType::TryGetMaxLogicalType(*connection.context, left_type, right_type, target)) return;
            target = d::LogicalType::NormalizeType(target);
            require_qualified(c::AnnotatedType(target));
            result.emplace(std::move(target));
        });
        return result;
    };
    c::CastSupport::CastFactory cast = [&connection](c::Expression::Ptr child, d::LogicalType target) {
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(std::make_shared<c::Cast>(std::move(child), std::move(target)));
    };
    return {std::move(two), std::move(common), std::move(cast)};
}
c::WindowFrameTypeCoercionBindings native_window_frame_type_coercion_bindings(d::Connection &connection) {
    c::WindowFrameTypeCoercionBindings::CanCast can_cast = [&connection](const c::AnnotatedType &source, const c::AnnotatedType &target) -> std::optional<bool> {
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
    };
    c::CastSupport::CastFactory cast = [&connection](c::Expression::Ptr child, d::LogicalType target) {
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(std::make_shared<c::Cast>(std::move(child), std::move(target)));
    };
    return {std::move(can_cast), std::move(cast)};
}
c::FunctionArgumentTypeCoercionBindings native_function_argument_type_coercion_bindings(d::Connection &connection, c::FieldNameEquality names_equal) {
    c::FunctionArgumentTypeCoercionBindings::FindWiderType common = [&connection](const c::Expression &owner, const c::Expression::Children &values) -> std::optional<c::AnnotatedType> {
        if (!dynamic_cast<const c::CreateArray *>(&owner) && !dynamic_cast<const c::CreateMap *>(&owner) &&
            !dynamic_cast<const c::Coalesce *>(&owner) && !dynamic_cast<const c::Least *>(&owner))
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
                // COALESCE and Least instead consult the native merge each time.
                if (templated && target == types[i]) continue;
                if (!d::LogicalType::TryGetMaxLogicalType(*connection.context,target,types[i],target)) return;
            }
            target=d::LogicalType::NormalizeType(target);
            require_qualified(c::AnnotatedType(target));result.emplace(std::move(target));
        });
        return result;
    };
    c::FunctionArgumentTypeCoercionBindings::FindWiderType without_string = [common](const c::Expression &owner, const c::Expression::Children &values) {
        if (!dynamic_cast<const c::Least *>(&owner)) throw std::logic_error("unexpected native no-string-promotion coercion owner");
        // Native Least uses its own TryGetMaxLogicalType fold, without a Spark
        // string-promotion table. Its execution qualification is separate.
        return common(owner,values);
    };
    c::CastSupport::CastFactory cast = [&connection](c::Expression::Ptr child,d::LogicalType target){
        return CatalystExpressionCompiler(connection,c::AttributeSeq({})).bind_cast(std::make_shared<c::Cast>(std::move(child),std::move(target)));
    };
    return {std::move(common),std::move(without_string),std::move(cast),std::move(names_equal)};
}
c::ConcatTypeCoercion::ImplicitCast native_concat_type_coercion_cast(d::Connection &connection) {
    return [&connection](const c::Expression::Ptr &child, const c::NativeInputType &target) -> std::optional<c::Expression::Ptr> {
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
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(std::make_shared<c::Cast>(child, d::LogicalType::VARCHAR));
    };
}
c::StringPromotionTypeCoercionBindings native_string_promotion_type_coercion_bindings(d::Connection &connection, bool cast_datetime_to_string) {
    c::StringPromotionTypeCoercionBindings::CommonType common = [&connection, cast_datetime_to_string](const std::shared_ptr<const c::BinaryComparison> &comparison) -> std::optional<c::AnnotatedType> {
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
        if (dynamic_cast<const c::EqualTo *>(comparison.get())) operation = d::ExpressionType::COMPARE_EQUAL;
        else if (dynamic_cast<const c::EqualNullSafe *>(comparison.get())) operation = d::ExpressionType::COMPARE_NOT_DISTINCT_FROM;
        else if (dynamic_cast<const c::LessThan *>(comparison.get())) operation = d::ExpressionType::COMPARE_LESSTHAN;
        else if (dynamic_cast<const c::LessThanOrEqual *>(comparison.get())) operation = d::ExpressionType::COMPARE_LESSTHANOREQUALTO;
        else if (dynamic_cast<const c::GreaterThan *>(comparison.get())) operation = d::ExpressionType::COMPARE_GREATERTHAN;
        else if (dynamic_cast<const c::GreaterThanOrEqual *>(comparison.get())) operation = d::ExpressionType::COMPARE_GREATERTHANOREQUALTO;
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
    };
    c::CastSupport::CastFactory cast = [&connection](c::Expression::Ptr child, d::LogicalType target) {
        require_qualified(c::AnnotatedType(child->data_type(), child->type_annotations()));
        require_qualified(c::AnnotatedType(target));
        if (child->data_type().id() == d::LogicalTypeId::VARCHAR && !d::StringType::GetCollation(child->data_type()).empty())
            throw c::UnsupportedAnalysisPath("native string promotion cast collation requires qualified provider");
        connection.context->RunFunctionInTransaction([&] {
            auto &casts = d::CastFunctionSet::Get(*connection.context);
            if (casts.CanOverrideDefaultCast(child->data_type(), target))
                throw c::UnsupportedAnalysisPath("native string promotion custom cast requires qualified provider");
        });
        return CatalystExpressionCompiler(connection, c::AttributeSeq({})).bind_cast(std::make_shared<c::Cast>(std::move(child), std::move(target)));
    };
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
c::AnsiStringPromotionTypeCoercionBindings native_ansi_string_promotion_type_coercion_bindings(d::Connection &connection) {
    auto ordinary = native_string_promotion_type_coercion_bindings(connection);
    c::AnsiStringPromotionTypeCoercionBindings::WiderType wider = [&connection](const c::AnnotatedType &left, const c::AnnotatedType &right) -> std::optional<c::AnnotatedType> {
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
    };
    c::AnsiStringPromotionTypeCoercionBindings::BinaryType binary = [&connection, comparison_type = ordinary.comparison_type](const std::shared_ptr<const c::BinaryOperator> &expression) -> std::optional<c::AnnotatedType> {
        if (!expression) throw std::invalid_argument("native ANSI string binary context missing");
        if (!ansi_string_pair(c::AnnotatedType(expression->left()->data_type(), expression->left()->type_annotations()),
                              c::AnnotatedType(expression->right()->data_type(), expression->right()->type_annotations()))) return {};
        if (auto comparison = std::dynamic_pointer_cast<const c::BinaryComparison>(expression)) return comparison_type(comparison);
        auto arithmetic = std::dynamic_pointer_cast<const c::BinaryArithmetic>(expression);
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
    };
    return {std::move(wider), std::move(binary), std::move(ordinary.cast)};
}
c::StringLiteralTypeCoercion::NativeBindings native_string_literal_type_coercion_bindings(d::Connection &connection) {
    auto cast = native_string_promotion_type_coercion_bindings(connection).cast;
    c::StringLiteralTypeCoercion::Evaluator evaluate = [&connection](const c::Expression::Ptr &expression, const std::string &function) {
        // Compile and validate outside the conversion-error translation boundary.
        auto native = CatalystExpressionCompiler(connection, c::AttributeSeq({})).compile(expression);
        try {
            return evaluate_native_constant(connection, *native);
        } catch (const d::Exception &error) {
            if (d::ErrorData(error).Type() != d::ExceptionType::CONVERSION) throw;
            throw c::AnalysisException("SECOND_FUNCTION_ARGUMENT_NOT_INTEGER", "22023", {{"functionName", function}},
                expression->origin(), "The second argument of " + function + " function needs to be an integer.", std::current_exception());
        }
    };
    return {std::move(cast), std::move(evaluate)};
}
} // namespace cspark
