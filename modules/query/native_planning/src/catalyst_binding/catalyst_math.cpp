#include "udf_context.hpp"
#include "expression_comparison.hpp"
#include "numeric_resolution.hpp"
#include "../shared/mapped_numeric.hpp"
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_math.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
namespace lemo {
namespace c = catalyst; namespace d = duckdb;
namespace {
using binding_detail::NumericOp;
using binding_detail::numeric_name;
constexpr udf::LogicalUdf<c::UnaryMathKind> unary_math_logical[] = {
    {c::UnaryMathKind::Acos, "ACOS", 1, 1},
    {c::UnaryMathKind::Asin, "ASIN", 1, 1},
    {c::UnaryMathKind::Atan, "ATAN", 1, 1},
    {c::UnaryMathKind::Cbrt, "CBRT", 1, 1},
    {c::UnaryMathKind::Ceil, "CEIL", 1, 1},
    {c::UnaryMathKind::Cos, "COS", 1, 1},
    {c::UnaryMathKind::Sec, "SEC", 1, 1},
    {c::UnaryMathKind::Cosh, "COSH", 1, 1},
    {c::UnaryMathKind::Acosh, "ACOSH", 1, 1},
    {c::UnaryMathKind::Exp, "EXP", 1, 1},
    {c::UnaryMathKind::Expm1, "EXPM1", 1, 1},
    {c::UnaryMathKind::Floor, "FLOOR", 1, 1},
    {c::UnaryMathKind::Log, "LN", 1, 1},
    {c::UnaryMathKind::Log2, "LOG2", 1, 1},
    {c::UnaryMathKind::Log10, "LOG10", 1, 1},
    {c::UnaryMathKind::Log1p, "LOG1P", 1, 1},
    {c::UnaryMathKind::Rint, "RINT", 1, 1},
    {c::UnaryMathKind::Signum, "SIGNUM", 1, 1},
    {c::UnaryMathKind::Sin, "SIN", 1, 1},
    {c::UnaryMathKind::Csc, "CSC", 1, 1},
    {c::UnaryMathKind::Sinh, "SINH", 1, 1},
    {c::UnaryMathKind::Asinh, "ASINH", 1, 1},
    {c::UnaryMathKind::Sqrt, "SQRT", 1, 1},
    {c::UnaryMathKind::Tan, "TAN", 1, 1},
    {c::UnaryMathKind::Cot, "COT", 1, 1},
    {c::UnaryMathKind::Tanh, "TANH", 1, 1},
    {c::UnaryMathKind::Atanh, "ATANH", 1, 1},
    {c::UnaryMathKind::ToDegrees, "DEGREES", 1, 1},
    {c::UnaryMathKind::ToRadians, "RADIANS", 1, 1},
};
constexpr udf::PhysicalUdf<c::UnaryMathKind, const char *> unary_math_physical[] = {
    {c::UnaryMathKind::Acos, "acos"},
    {c::UnaryMathKind::Asin, "asin"},
    {c::UnaryMathKind::Atan, "atan"},
    {c::UnaryMathKind::Cbrt, numeric_name(NumericOp::Cbrt)},
    {c::UnaryMathKind::Ceil, numeric_name(NumericOp::Ceil)},
    {c::UnaryMathKind::Cos, "cos"},
    {c::UnaryMathKind::Sec, "cos"},
    {c::UnaryMathKind::Cosh, "cosh"},
    {c::UnaryMathKind::Acosh, "acosh"},
    {c::UnaryMathKind::Exp, numeric_name(NumericOp::Exp)},
    {c::UnaryMathKind::Expm1, "expm1"},
    {c::UnaryMathKind::Floor, numeric_name(NumericOp::Floor)},
    {c::UnaryMathKind::Log, numeric_name(NumericOp::Ln)},
    {c::UnaryMathKind::Log2, "log2"},
    {c::UnaryMathKind::Log10, numeric_name(NumericOp::Log10)},
    {c::UnaryMathKind::Log1p, "log1p"},
    {c::UnaryMathKind::Rint, "round_even"},
    {c::UnaryMathKind::Signum, numeric_name(NumericOp::Sign)},
    {c::UnaryMathKind::Sin, "sin"},
    {c::UnaryMathKind::Csc, "sin"},
    {c::UnaryMathKind::Sinh, "sinh"},
    {c::UnaryMathKind::Asinh, "asinh"},
    {c::UnaryMathKind::Sqrt, numeric_name(NumericOp::Sqrt)},
    {c::UnaryMathKind::Tan, "tan"},
    {c::UnaryMathKind::Cot, "cot"},
    {c::UnaryMathKind::Tanh, "tanh"},
    {c::UnaryMathKind::Atanh, "atanh"},
    {c::UnaryMathKind::ToDegrees, "degrees"},
    {c::UnaryMathKind::ToRadians, "radians"},
};
static_assert(udf::complete(unary_math_logical, unary_math_physical));
d::unique_ptr<d::Expression> bind_template(d::Connection &connection, c::UnaryMathKind kind, const c::AnnotatedType &argument) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type, 0));
    const auto native = udf::select(udf::lookup(unary_math_logical, kind), 1,
        binding_detail::udf_facts(connection), unary_math_physical);
    if (kind == c::UnaryMathKind::Sec || kind == c::UnaryMathKind::Csc) {
        auto denominator = bind_native_scalar(connection, "main", native, std::move(arguments));
        d::vector<d::unique_ptr<d::Expression>> division;
        division.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::DOUBLE(1)));
        division.push_back(std::move(denominator));
        return bind_native_scalar(connection, "main", "/", std::move(division));
    }
    if (kind == c::UnaryMathKind::Rint) arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(0)));
    return bind_native_scalar(connection, "main", native, std::move(arguments));
}
bool same_kernels(const d::Expression &a, const d::Expression &b) {
    if (a.GetExpressionClass() != b.GetExpressionClass() || !a.GetReturnType().EqualsIncludingCollation(b.GetReturnType())) return false;
    const auto *af = dynamic_cast<const d::BoundFunctionExpression *>(&a), *bf = dynamic_cast<const d::BoundFunctionExpression *>(&b);
    if (bool(af) != bool(bf)) return false;
    if (af) {
        auto ac = af->Function().GetCallbacks(), bc = bf->Function().GetCallbacks();
        if (ac.statistics != bc.statistics) {
            if (a.GetReturnType().id() != d::LogicalTypeId::DECIMAL) return false;
            ac.statistics = nullptr; bc.statistics = nullptr;
        }
        if (!(ac == bc) || !(af->Function().GetProperties() == bf->Function().GetProperties())) return false;
    }
    std::vector<const d::Expression *> left, right;
    d::ExpressionIterator::EnumerateChildren(a, [&](const d::Expression &child) { left.push_back(&child); });
    d::ExpressionIterator::EnumerateChildren(b, [&](const d::Expression &child) { right.push_back(&child); });
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!same_kernels(*left[i], *right[i])) return false;
    return true;
}
constexpr udf::LogicalUdf<c::LeafMathKind> leaf_logical[] = {
    {c::LeafMathKind::EulerNumber, "E", 0, 0},
    {c::LeafMathKind::Pi, "PI", 0, 0},
};
constexpr udf::PhysicalUdf<c::LeafMathKind, const char *> leaf_physical[] = {
    {c::LeafMathKind::EulerNumber, "exp"},
    {c::LeafMathKind::Pi, "pi"},
};
static_assert(udf::complete(leaf_logical, leaf_physical));
constexpr udf::LogicalUdf<c::BinaryMathKind> binary_math_logical[] = {
    {c::BinaryMathKind::Atan2, "ATAN2", 2, 2},
    {c::BinaryMathKind::Pow, "POW", 2, 2},
    {c::BinaryMathKind::Hypot, "HYPOT", 2, 2},
    {c::BinaryMathKind::Logarithm, "LOGARITHM", 2, 2, udf::domains(udf::Domain::Standard, udf::Domain::NaturalLog)},
};
constexpr udf::PhysicalUdf<c::BinaryMathKind, const char *> binary_math_physical[] = {
    {c::BinaryMathKind::Atan2, "atan2"},
    {c::BinaryMathKind::Pow, numeric_name(NumericOp::Pow)},
    {c::BinaryMathKind::Hypot, "hypot"},
    {c::BinaryMathKind::Logarithm, numeric_name(NumericOp::Log)},
    {c::BinaryMathKind::Logarithm, numeric_name(NumericOp::Ln), {udf::Domain::NaturalLog}},
};
static_assert(udf::complete(binary_math_logical, binary_math_physical));
d::unique_ptr<d::Expression> bind_leaf_template(d::Connection &connection, c::LeafMathKind kind) {
    const auto native = udf::select(udf::lookup(leaf_logical, kind), 0,
        binding_detail::udf_facts(connection), leaf_physical);
    d::vector<d::unique_ptr<d::Expression>> arguments;
    if (kind == c::LeafMathKind::EulerNumber)
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::DOUBLE(1)));
    return bind_native_scalar(connection, "main", native, std::move(arguments));
}
const char *binary_math_name(d::Connection &connection, c::BinaryMathKind kind, size_t arity, bool natural) {
    const auto domain = natural ? udf::Domain::NaturalLog : udf::Domain::Standard;
    return udf::select(udf::lookup(binary_math_logical, kind), arity,
        binding_detail::udf_facts(connection, domain), binary_math_physical);
}
d::unique_ptr<d::Expression> bind_binary_template(d::Connection &connection, c::BinaryMathKind kind,
    const std::vector<c::AnnotatedType> &arguments, bool natural) {
    const auto native = binary_math_name(connection, kind, arguments.size(), natural);
    d::vector<d::unique_ptr<d::Expression>> children;
    for (size_t i = natural ? 1 : 0; i < arguments.size(); ++i)
        children.push_back(d::make_uniq<d::BoundReferenceExpression>(arguments[i].native_type, i));
    return bind_native_scalar(connection, "main", native, std::move(children));
}
bool math_may_introduce_null(const d::Expression &expression) {
    // Numeric casts may be replaced by registered engine casts, including ones
    // producing NULL for non-NULL input. Do not infer their behavior from types.
    if (d::BoundCastExpression::IsCast(expression)) return true;
    bool result = false;
    d::ExpressionIterator::EnumerateChildren(expression, [&](const d::Expression &child) {
        result = result || math_may_introduce_null(child);
    });
    return result;
}
template<class Interface, class Kind>
class MathDefinition final : public Interface {
    using Fields = c::PlanningFields<Kind, c::QualifiedNative<std::vector<c::AnnotatedType>>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, bool, bool, bool, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<MathDefinition>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, Kind kind, std::vector<c::AnnotatedType> arguments, NativeExpressionSnapshot snapshot, bool ieee, bool nullable, bool natural = false) {
        auto value_0 = kind;
        auto value_1 = c::qualify_native(std::move(arguments));
        auto value_2 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_3 = c::qualify_native(std::move(snapshot));
        auto value_4 = ieee;
        auto value_5 = natural;
        auto value_6 = nullable;
        auto value_7 = "native_math_" + std::to_string(static_cast<int>(kind));
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4), std::move(value_5), std::move(value_6), std::move(value_7)))};
    }
public:
    NativeScalarSelection selection() const {
        const auto dialect = stored_snapshot().sql_dialect;
        if constexpr (std::is_same_v<Kind, c::LeafMathKind>) {
            return binding_detail::describe_catalog(kind(), 0, dialect, leaf_logical, leaf_physical);
        } else {
            return binding_detail::describe_catalog(kind(), 2, dialect, binary_math_logical, binary_math_physical,
                natural_log() ? udf::Domain::NaturalLog : udf::Domain::Standard);
        }
    }
    MathDefinition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : Interface(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { Interface::Trace(v); fields_.Trace(v); }
    Kind kind() const override { return stored_kind(); }
    bool natural_log() const { return stored_natural(); }
    bool null_intolerant() const { return true; }
    bool result_nullable() const override { return stored_nullable(); }
    std::vector<c::AnnotatedType> input_types() const override { return stored_arguments(); }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override { return stored_name(); }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    bool throwable() const override { return stored_snapshot().properties.can_throw; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition = dynamic_cast<const MathDefinition *>(&other);
        return definition && stored_kind() == definition->stored_kind() && stored_arguments() == definition->stored_arguments() &&
            stored_ieee() == definition->stored_ieee() && stored_natural() == definition->stored_natural() && stored_nullable() == definition->stored_nullable() && binding_detail::same_snapshot(stored_snapshot(), definition->stored_snapshot());
    }
    size_t hash_code() const override {
        return std::hash<std::string>{}(stored_snapshot().payload) ^ (static_cast<size_t>(stored_kind()) << 4) ^
            static_cast<size_t>(stored_ieee()) ^ (static_cast<size_t>(stored_natural()) << 1) ^ (static_cast<size_t>(stored_nullable()) << 2);
    }
    d::unique_ptr<d::Expression> restore(d::Connection &connection, d::unique_ptr<d::Expression> fresh) const {
        if (binding_policy(connection).ieee != stored_ieee()) throw std::invalid_argument("math IEEE binding environment changed");
        if (math_may_introduce_null(*fresh) != stored_nullable() || !binding_detail::same_snapshot(stored_snapshot(), snapshot_native_expression(connection, *fresh)))
            throw std::invalid_argument("native math binding environment changed");
        auto restored = restore_native_expression(connection, stored_snapshot());
        if (!same_kernels(*restored, *fresh)) throw std::invalid_argument("native math kernel changed");
        return restored;
    }
private:
    const Fields fields_;
    const Kind &stored_kind() const { return fields_.template get<0>(); }
    const std::vector<c::AnnotatedType> &stored_arguments() const { return fields_.template get<1>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.template get<2>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.template get<3>().get(); }
    const bool &stored_ieee() const { return fields_.template get<4>(); }
    const bool &stored_natural() const { return fields_.template get<5>(); }
    const bool &stored_nullable() const { return fields_.template get<6>(); }
    const std::string &stored_name() const { return fields_.template get<7>(); }

};
using LeafDefinition = MathDefinition<c::NativeLeafMathDefinition, c::LeafMathKind>;
using BinaryDefinition = MathDefinition<c::NativeBinaryMathDefinition, c::BinaryMathKind>;
enum class FactorialOp { Factorial };
constexpr udf::LogicalUdf<FactorialOp> factorial_ops[] = {{FactorialOp::Factorial, "FACTORIAL", 1, 1}};
constexpr udf::PhysicalUdf<FactorialOp, const char *> factorial_providers[] = {{FactorialOp::Factorial, "factorial"}};
static_assert(udf::complete(factorial_ops, factorial_providers));
d::unique_ptr<d::Expression> bind_factorial_template(d::Connection &connection, const c::AnnotatedType &argument) {
    d::vector<d::unique_ptr<d::Expression>> children;
    children.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type,0));
    const auto native = udf::select(factorial_ops[0], children.size(), binding_detail::udf_facts(connection),
        factorial_providers);
    return bind_native_scalar(connection, "main", native, std::move(children));
}
constexpr udf::LogicalUdf<c::RoundKind> round_logical[] = {
    {c::RoundKind::Round, "ROUND", 2, 2, udf::domains(udf::Domain::FrozenPrecision)},
    {c::RoundKind::BRound, "BROUND", 2, 2, udf::domains(udf::Domain::FrozenPrecision)},
};
constexpr udf::PhysicalUdf<c::RoundKind, const char *> round_physical[] = {
    {c::RoundKind::Round, numeric_name(NumericOp::Round), {udf::Domain::FrozenPrecision}},
    {c::RoundKind::BRound, numeric_name(NumericOp::RoundEven), {udf::Domain::FrozenPrecision}},
};
static_assert(udf::complete(round_logical, round_physical));
d::unique_ptr<d::Expression> bind_round_template(d::Connection &connection,c::RoundKind kind,const c::AnnotatedType &argument,const d::Value &scale) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type,0));
    arguments.push_back(d::make_uniq<d::BoundConstantExpression>(scale));
    auto result=bind_native_scalar(connection,"main",udf::select(udf::lookup(round_logical, kind), 2,
        binding_detail::udf_facts(connection, udf::Domain::FrozenPrecision), round_physical),std::move(arguments));
    // Spark RoundBase evaluates its cached scale before the value child. A
    // typed native NULL contains no reference to the unused value expression.
    if (scale.IsNull()) return d::make_uniq<d::BoundConstantExpression>(d::Value(result->GetReturnType()));
    return result;
}
class RoundDefinition final : public c::NativeRoundDefinition {
    using Fields = c::PlanningFields<c::RoundKind, bool, c::QualifiedNative<std::vector<c::AnnotatedType>>, cppgc::Member<const c::Expression>, c::QualifiedNative<d::Value>, c::QualifiedNative<NativeExpressionSnapshot>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<RoundDefinition>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::RoundKind kind, bool ansi, std::vector<c::AnnotatedType> arguments, c::Expression::Ptr scale, d::Value scale_value, NativeExpressionSnapshot scale_snapshot, NativeExpressionSnapshot snapshot) {
        auto value_0 = kind;
        auto value_1 = ansi;
        auto value_2 = c::qualify_native(std::move(arguments));
        auto value_3 = access.member(scale);
        auto value_4 = c::qualify_native(std::move(scale_value));
        auto value_5 = c::qualify_native(std::move(scale_snapshot));
        auto value_6 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_7 = c::qualify_native(std::move(snapshot));
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4), std::move(value_5), std::move(value_6), std::move(value_7)))};
    }
public:
    NativeScalarSelection selection() const {
        return binding_detail::describe_catalog(kind(), 2, stored_snapshot().sql_dialect,
            round_logical, round_physical, udf::Domain::FrozenPrecision, NativeScalarKernel::FrozenPrecision);
    }
    RoundDefinition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeRoundDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeRoundDefinition::Trace(v); fields_.Trace(v); }
    c::RoundKind kind() const override { return stored_kind(); }
    bool ansi_enabled() const override { return stored_ansi(); }
    const d::Value &prepared_scale() const { return stored_scale_value(); }
    bool accepts_scale(const c::Expression &scale) const override {
        if (scale.fast_equals(*stored_scale())) return true;
        const auto *literal=dynamic_cast<const c::Literal *>(&scale);
        return literal && literal->data_type()==d::LogicalType::INTEGER && d::Value::NotDistinctFrom(literal->value(),stored_scale_value());
    }
    std::vector<c::AnnotatedType> input_types() const override { return stored_arguments(); }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override {
        static const std::string round = numeric_name(NumericOp::Round);
        static const std::string even = numeric_name(NumericOp::RoundEven);
        return stored_kind() == c::RoundKind::Round ? round : even;
    }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression && stored_scale_snapshot().properties.consistent && !stored_scale_snapshot().properties.volatile_expression; }
    bool throwable() const override { return stored_snapshot().properties.can_throw || stored_scale_snapshot().properties.can_throw; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition=dynamic_cast<const RoundDefinition *>(&other);
        return definition && stored_kind()==definition->stored_kind() && stored_ansi()==definition->stored_ansi() && stored_arguments()==definition->stored_arguments() &&
            stored_scale()->fast_equals(*definition->stored_scale()) && d::Value::NotDistinctFrom(stored_scale_value(),definition->stored_scale_value()) &&
            binding_detail::same_snapshot(stored_scale_snapshot(),definition->stored_scale_snapshot()) && binding_detail::same_snapshot(stored_snapshot(),definition->stored_snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(stored_snapshot().payload) ^ std::hash<std::string>{}(stored_scale_snapshot().payload) ^ static_cast<size_t>(stored_kind()) ^ (static_cast<size_t>(stored_ansi())<<1); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        // The scale is query control state already evaluated once. Rebuilding
        // its original expression here could execute constant bind callbacks
        // again; the Task needs only the cached native INTEGER value.
        auto current=bind_round_template(connection,stored_kind(),stored_arguments()[0],stored_scale_value());
        if (!binding_detail::same_snapshot(stored_snapshot(),snapshot_native_expression(connection,*current))) throw std::invalid_argument("native round binding environment changed");
        auto restored=restore_native_expression(connection,stored_snapshot());
        if (!same_kernels(*current,*restored)) throw std::invalid_argument("native round kernel changed");
        return restored;
    }
private:
    const Fields fields_;
    const c::RoundKind &stored_kind() const { return fields_.template get<0>(); }
    const bool &stored_ansi() const { return fields_.template get<1>(); }
    const std::vector<c::AnnotatedType> &stored_arguments() const { return fields_.template get<2>().get(); }
    c::Expression::Ptr stored_scale() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.template get<3>()); }
    const d::Value &stored_scale_value() const { return fields_.template get<4>().get(); }
    const NativeExpressionSnapshot &stored_scale_snapshot() const { return fields_.template get<5>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.template get<6>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.template get<7>().get(); }

};
constexpr udf::LogicalUdf<c::BinHexKind> encoding_logical[] = {
    {c::BinHexKind::Bin, "BIN", 1, 1},
    {c::BinHexKind::Hex, "HEX", 1, 1},
};
constexpr udf::PhysicalUdf<c::BinHexKind, const char *> encoding_physical[] = {
    {c::BinHexKind::Bin, "bin"},
    {c::BinHexKind::Hex, "hex"},
};
static_assert(udf::complete(encoding_logical, encoding_physical));
d::unique_ptr<d::Expression> bind_encoding_template(d::Connection &connection,c::BinHexKind kind,const c::AnnotatedType &argument) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type,0));
    return bind_native_scalar(connection,"main",udf::select(udf::lookup(encoding_logical, kind), 1,
        binding_detail::udf_facts(connection), encoding_physical),std::move(arguments));
}
bool encoding_may_introduce_null(const d::Expression &expression) {
    // Only the fixed encoding kernel directly over its input slot has the
    // non-NULL guarantee. Native casts or any preparation remain conservative.
    const auto *function=dynamic_cast<const d::BoundFunctionExpression *>(&expression);
    if (!function || function->GetChildren().size()!=1) return true;
    const auto *reference=dynamic_cast<const d::BoundReferenceExpression *>(function->GetChildren()[0].get());
    return !reference || reference->Index()!=0;
}
class EncodingDefinition final : public c::NativeBinHexDefinition {
    using Fields = c::PlanningFields<c::BinHexKind, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, bool, bool>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<EncodingDefinition>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::BinHexKind kind, c::AnnotatedType argument, NativeExpressionSnapshot snapshot, bool nullable, bool null_intolerant) {
        auto value_0 = kind;
        auto value_1 = c::qualify_native(std::move(argument));
        auto value_2 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_3 = c::qualify_native(std::move(snapshot));
        auto value_4 = nullable;
        auto value_5 = null_intolerant;
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4), std::move(value_5)))};
    }
public:
    NativeScalarSelection selection() const {
        return binding_detail::describe_catalog(kind(), 1, stored_snapshot().sql_dialect,
            encoding_logical, encoding_physical);
    }
    EncodingDefinition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeBinHexDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeBinHexDefinition::Trace(v); fields_.Trace(v); }
    c::BinHexKind kind() const override { return stored_kind(); }
    std::vector<c::AnnotatedType> input_types() const override { return {stored_argument()}; }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override { static const std::string bin="bin",hex="hex";return stored_kind()==c::BinHexKind::Bin?bin:hex; }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    bool throwable() const override { return stored_snapshot().properties.can_throw; }
    bool result_nullable() const override { return stored_nullable(); }
    bool null_intolerant() const override { return stored_null_intolerant(); }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition=dynamic_cast<const EncodingDefinition *>(&other);
        return definition && stored_kind()==definition->stored_kind() && stored_argument()==definition->stored_argument() && stored_nullable()==definition->stored_nullable() &&
            stored_null_intolerant()==definition->stored_null_intolerant() && binding_detail::same_snapshot(stored_snapshot(),definition->stored_snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(stored_snapshot().payload) ^ (static_cast<size_t>(stored_kind())<<3) ^ static_cast<size_t>(stored_nullable()); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        auto current=bind_encoding_template(connection,stored_kind(),stored_argument());
        if (encoding_may_introduce_null(*current)!=stored_nullable() || current->PropagatesNullValues()!=stored_null_intolerant() ||
            !binding_detail::same_snapshot(stored_snapshot(),snapshot_native_expression(connection,*current))) throw std::invalid_argument("native encoding binding environment changed");
        auto restored=restore_native_expression(connection,stored_snapshot());
        if (!same_kernels(*current,*restored)) throw std::invalid_argument("native encoding kernel changed");
        return restored;
    }
private:
    const Fields fields_;
    const c::BinHexKind &stored_kind() const { return fields_.template get<0>(); }
    const c::AnnotatedType &stored_argument() const { return fields_.template get<1>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.template get<2>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.template get<3>().get(); }
    const bool &stored_nullable() const { return fields_.template get<4>(); }
    const bool &stored_null_intolerant() const { return fields_.template get<5>(); }

};
template<class Node>execution::PlanningBorrow<const Node> bind_encoding(d::Connection &connection,const execution::PlanningBorrow<const Node> &expression,c::BinHexKind kind) {
    auto access = execution::CurrentAccess::get();
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("Bin/Hex requires resolved child");
    if (!expression->input_types()[0].accepts_type(expression->child()->data_type())) throw std::invalid_argument("Bin/Hex requires native numeric/string/blob input family");
    const c::AnnotatedType argument{expression->child()->data_type(),expression->child()->type_annotations()};
    auto native=bind_encoding_template(connection,kind,argument);
    return expression->with_native_definition(c::NodeFactory<EncodingDefinition>::make(access, kind,argument,snapshot_native_expression(connection,*native),encoding_may_introduce_null(*native),native->PropagatesNullValues()));
}
template<class Node>d::unique_ptr<d::Expression> restore_encoding(d::Connection &connection,const Node &expression,c::BinHexKind kind) {
    const auto *definition=expression.binding_matches_input()?dynamic_cast<const EncodingDefinition *>(expression.function().operator->()):nullptr;
    if (!definition || definition->kind()!=kind) throw std::invalid_argument("Bin/Hex requires a valid native definition provider");
    return definition->restore(connection);
}
class FactorialDefinition final : public c::NativeScalarFunction {
    using Fields = c::PlanningFields<c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<FactorialDefinition>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::AnnotatedType argument, NativeExpressionSnapshot snapshot) {
        auto value_0 = c::qualify_native(std::move(argument));
        auto value_1 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_2 = c::qualify_native(std::move(snapshot));
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2)))};
    }
public:
    NativeScalarSelection selection() const {
        return binding_detail::describe_catalog(FactorialOp::Factorial, 1, stored_snapshot().sql_dialect,
            factorial_ops, factorial_providers);
    }
    FactorialDefinition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeScalarFunction(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeScalarFunction::Trace(v); fields_.Trace(v); }
    std::vector<c::AnnotatedType> input_types() const override { return {stored_argument()}; }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override { static const std::string name="factorial"; return name; }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    bool throwable() const override { return stored_snapshot().properties.can_throw; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition=dynamic_cast<const FactorialDefinition *>(&other);
        return definition && stored_argument()==definition->stored_argument() && binding_detail::same_snapshot(stored_snapshot(),definition->stored_snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(stored_snapshot().payload); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        auto current=bind_factorial_template(connection,stored_argument());
        if (!binding_detail::same_snapshot(stored_snapshot(),snapshot_native_expression(connection,*current))) throw std::invalid_argument("native factorial binding environment changed");
        auto restored=restore_native_expression(connection,stored_snapshot());
        if (!same_kernels(*current,*restored)) throw std::invalid_argument("native factorial kernel changed");
        return restored;
    }
private:
    const Fields fields_;
    const c::AnnotatedType &stored_argument() const { return fields_.template get<0>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.template get<1>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.template get<2>().get(); }

};
class Definition final : public c::NativeUnaryMathDefinition {
    using Fields = c::PlanningFields<c::UnaryMathKind, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, bool, bool, std::string>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, c::UnaryMathKind kind, c::AnnotatedType argument, NativeExpressionSnapshot snapshot, bool null_intolerant, bool ieee) {
        auto value_0 = kind;
        auto value_1 = c::qualify_native(std::move(argument));
        auto value_2 = c::qualify_native(c::AnnotatedType(snapshot.properties.type));
        auto value_3 = c::qualify_native(std::move(snapshot));
        auto value_4 = null_intolerant;
        auto value_5 = ieee;
        auto value_6 = std::string(udf::lookup(unary_math_logical, kind).name);
        for (auto &ch : value_6) if (ch >= 'A' && ch <= 'Z') ch += 'a' - 'A';
        if (kind == c::UnaryMathKind::Rint) value_6 = "round_even";
        if (kind == c::UnaryMathKind::Signum) value_6 = numeric_name(NumericOp::Sign);
        return {Fields(std::make_tuple(std::move(value_0), std::move(value_1), std::move(value_2), std::move(value_3), std::move(value_4), std::move(value_5), std::move(value_6)))};
    }
public:
    NativeScalarSelection selection() const {
        auto result = binding_detail::describe_catalog(kind(), 1, stored_snapshot().sql_dialect,
            unary_math_logical, unary_math_physical);
        if (kind() == c::UnaryMathKind::Sec || kind() == c::UnaryMathKind::Csc) {
            result.native_name = "1 / " + result.native_name;
            result.kernel = NativeScalarKernel::Expression;
        }
        return result;
    }
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeUnaryMathDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeUnaryMathDefinition::Trace(v); fields_.Trace(v); }
    c::UnaryMathKind kind() const override { return stored_kind(); }
    std::vector<c::AnnotatedType> input_types() const override { return {stored_argument()}; }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override { return stored_name(); }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    bool throwable() const override { return stored_snapshot().properties.can_throw; }
    bool null_intolerant() const override { return stored_null_intolerant(); }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *value = dynamic_cast<const Definition *>(&other);
        return value && stored_kind() == value->stored_kind() && stored_argument() == value->stored_argument() && stored_result() == value->stored_result() &&
            stored_null_intolerant() == value->stored_null_intolerant() && stored_ieee() == value->stored_ieee() && binding_detail::same_snapshot(stored_snapshot(), value->stored_snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(stored_snapshot().payload) ^ static_cast<size_t>(stored_kind()) ^ std::hash<bool>{}(stored_ieee()); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        if (binding_policy(connection).ieee != stored_ieee()) throw std::invalid_argument("Native unary math IEEE binding environment changed; rebind the expression");
        auto current = bind_template(connection, stored_kind(), stored_argument());
        if (current->PropagatesNullValues() != stored_null_intolerant() || !binding_detail::same_snapshot(snapshot_native_expression(connection, *current), stored_snapshot()))
            throw std::invalid_argument("Native unary math binding environment changed; rebind the expression");
        auto restored = restore_native_expression(connection, stored_snapshot());
        if (!same_kernels(*current, *restored)) throw std::invalid_argument("Native unary math restored calculation differs");
        return restored;
    }
private:
    const Fields fields_;
    const c::UnaryMathKind &stored_kind() const { return fields_.template get<0>(); }
    const c::AnnotatedType &stored_argument() const { return fields_.template get<1>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.template get<2>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.template get<3>().get(); }
    const bool &stored_null_intolerant() const { return fields_.template get<4>(); }
    const bool &stored_ieee() const { return fields_.template get<5>(); }
    const std::string &stored_name() const { return fields_.template get<6>(); }

};
}
execution::PlanningBorrow<const c::UnaryMathExpression> bind_native_unary_math(d::Connection &connection,
    const execution::PlanningBorrow<const c::UnaryMathExpression> &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("unary math requires resolved child");
    if (!expression->input_types()[0].accepts_type(expression->child()->data_type())) throw std::invalid_argument("unary math requires prepared numeric input family");
    const c::AnnotatedType argument{expression->child()->data_type(), expression->child()->type_annotations()};
    auto native = bind_template(connection, expression->kind(), argument);
    auto definition = c::NodeFactory<Definition>::make(access, expression->kind(), argument, snapshot_native_expression(connection, *native), native->PropagatesNullValues(), binding_policy(connection).ieee);
    return expression->with_native_definition(std::move(definition));
}
d::unique_ptr<d::Expression> restore_native_unary_math(d::Connection &connection, const c::UnaryMathExpression &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const Definition *>(expression.function().operator->()) : nullptr;
    if (!definition) throw std::invalid_argument("unary math requires a valid native definition provider");
    return definition->restore(connection);
}
execution::PlanningBorrow<const c::LeafMathExpression> bind_native_leaf_math(d::Connection &connection,
    const execution::PlanningBorrow<const c::LeafMathExpression> &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression) throw std::invalid_argument("leaf math requires expression");
    auto native = bind_leaf_template(connection, expression->kind());
    return expression->with_native_definition(c::NodeFactory<LeafDefinition>::make(access, expression->kind(),
        std::vector<c::AnnotatedType>{}, snapshot_native_expression(connection, *native), binding_policy(connection).ieee, math_may_introduce_null(*native)));
}
d::unique_ptr<d::Expression> restore_native_leaf_math(d::Connection &connection, const c::LeafMathExpression &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const LeafDefinition *>(expression.function().operator->()) : nullptr;
    if (!definition) throw std::invalid_argument("leaf math requires a valid native definition provider");
    return definition->restore(connection, bind_leaf_template(connection, expression.kind()));
}
execution::PlanningBorrow<const c::BinaryMathExpression> bind_native_binary_math(d::Connection &connection,
    const execution::PlanningBorrow<const c::BinaryMathExpression> &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression) throw std::invalid_argument("binary math requires expression");
    auto prepared = expression;
    for (size_t i = 0; i < prepared->children().size(); ++i) {
        auto leaf = access.cast<const c::LeafMathExpression>(prepared->children()[i]);
        if (leaf && !leaf->resolved()) {
            c::Expression::Children children(prepared->children().begin(), prepared->children().end()); children[i] = bind_native_leaf_math(connection, leaf);
            prepared = access.cast<const c::BinaryMathExpression>(prepared->with_new_children(std::move(children)));
        }
    }
    if (!prepared->children_resolved()) throw std::invalid_argument("binary math requires resolved children");
    std::vector<c::AnnotatedType> arguments;
    for (size_t i = 0; i < prepared->children().size(); ++i) {
        const auto &child = prepared->children()[i];
        if (!prepared->input_types()[i].accepts_type(child->data_type())) throw std::invalid_argument("binary math requires numeric input family");
        arguments.push_back({child->data_type(), child->type_annotations()});
    }
    auto native = bind_binary_template(connection, prepared->kind(), arguments, prepared->natural_log());
    return prepared->with_native_definition(c::NodeFactory<BinaryDefinition>::make(access, prepared->kind(), arguments,
        snapshot_native_expression(connection, *native), binding_policy(connection).ieee, math_may_introduce_null(*native), prepared->natural_log()));
}
d::unique_ptr<d::Expression> restore_native_binary_math(d::Connection &connection, const c::BinaryMathExpression &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const BinaryDefinition *>(expression.function().operator->()) : nullptr;
    if (!definition) throw std::invalid_argument("binary math requires a valid native definition provider");
    return definition->restore(connection, bind_binary_template(connection, expression.kind(), definition->input_types(), expression.natural_log()));
}
d::unique_ptr<d::Expression> compile_native_binary_math(d::Connection &connection, const c::BinaryMathExpression &expression,
    std::vector<d::unique_ptr<d::Expression>> arguments) {
    auto qualified = restore_native_binary_math(connection, expression);
    if ((expression.kind() != c::BinaryMathKind::Pow && expression.kind() != c::BinaryMathKind::Logarithm) ||
        expression.natural_log() || arguments.size() != 2)
        throw std::invalid_argument("native argument binding requires explicit binary POW or LOG");
    const auto inputs = expression.function()->input_types();
    d::vector<d::unique_ptr<d::Expression>> native;
    for (size_t i = 0; i < arguments.size(); ++i) {
        if (!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(inputs[i].native_type))
            throw std::invalid_argument("binary math argument type changed");
        native.push_back(std::move(arguments[i]));
    }
    const auto name = binary_math_name(connection, expression.kind(), arguments.size(), expression.natural_log());
    auto result = bind_native_scalar(connection, "main", name, std::move(native));
    if (!result->GetReturnType().EqualsIncludingCollation(expression.data_type()))
        throw std::invalid_argument("binary math result type changed");
    const auto *expected = dynamic_cast<const d::BoundFunctionExpression *>(qualified.get());
    const auto *actual = dynamic_cast<const d::BoundFunctionExpression *>(result.get());
    const auto *constant = dynamic_cast<const d::BoundConstantExpression *>(result.get());
    if (actual) {
        if (!expected || actual->BindInfo() || actual->GetChildren().size() != 2 ||
            !(actual->Function().GetCallbacks() == expected->Function().GetCallbacks()) ||
            !(actual->Function().GetProperties() == expected->Function().GetProperties()) ||
            !actual->Function().GetDefinition()->GetSignature().IsSameOverload(expected->Function().GetDefinition()->GetSignature()))
            throw std::invalid_argument("binary math compiled kernel changed");
    } else if (!constant || !constant->GetValue().IsNull()) {
        throw std::invalid_argument("binary math compiled root changed");
    }
    return result;
}
execution::PlanningBorrow<const c::Factorial> bind_native_factorial(d::Connection &connection,
    const execution::PlanningBorrow<const c::Factorial> &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("Factorial requires resolved child");
    if (!expression->input_types()[0].accepts_type(expression->child()->data_type())) throw std::invalid_argument("Factorial requires native integral input family");
    c::AnnotatedType argument{expression->child()->data_type(),expression->child()->type_annotations()};
    auto native=bind_factorial_template(connection,argument);
    return expression->with_native_definition(c::NodeFactory<FactorialDefinition>::make(access, argument,snapshot_native_expression(connection,*native)));
}
d::unique_ptr<d::Expression> restore_native_factorial(d::Connection &connection,const c::Factorial &expression) {
    const auto *definition=expression.binding_matches_input()?dynamic_cast<const FactorialDefinition *>(expression.function().operator->()):nullptr;
    if (!definition) throw std::invalid_argument("Factorial requires a valid native definition provider");
    return definition->restore(connection);
}
execution::PlanningBorrow<const c::Bin> bind_native_bin(d::Connection &connection,const execution::PlanningBorrow<const c::Bin> &expression) {
    return bind_encoding(connection,expression,c::BinHexKind::Bin);
}
d::unique_ptr<d::Expression> restore_native_bin(d::Connection &connection,const c::Bin &expression) {
    return restore_encoding(connection,expression,c::BinHexKind::Bin);
}
execution::PlanningBorrow<const c::Hex> bind_native_hex(d::Connection &connection,const execution::PlanningBorrow<const c::Hex> &expression) {
    return bind_encoding(connection,expression,c::BinHexKind::Hex);
}
d::unique_ptr<d::Expression> restore_native_hex(d::Connection &connection,const c::Hex &expression) {
    return restore_encoding(connection,expression,c::BinHexKind::Hex);
}
std::optional<NativeScalarSelection> binding_detail::math_selection(const c::NativeScalarFunction &function) {
    if (const auto *node = dynamic_cast<const RoundDefinition *>(&function)) return node->selection();
    if (const auto *node = dynamic_cast<const Definition *>(&function)) return node->selection();
    if (const auto *node = dynamic_cast<const LeafDefinition *>(&function)) return node->selection();
    if (const auto *node = dynamic_cast<const BinaryDefinition *>(&function)) return node->selection();
    if (const auto *node = dynamic_cast<const EncodingDefinition *>(&function)) return node->selection();
    if (const auto *node = dynamic_cast<const FactorialDefinition *>(&function)) return node->selection();
    return {};
}
execution::PlanningBorrow<const c::RoundBase> bind_native_round(d::Connection &connection,const execution::PlanningBorrow<const c::RoundBase> &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("RoundBase requires resolved children");
    const auto types=c::ExpectsInputTypes::check_input_data_types(c::Expression::Children(expression->children().begin(), expression->children().end()),expression->input_types());
    if (types.is_failure()) throw std::invalid_argument(types.message);
    if (!expression->scale()->foldable()) throw std::invalid_argument("NON_FOLDABLE_INPUT: scale");
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));auto scale=compiler.compile(expression->scale());
    auto scale_snapshot=snapshot_native_expression(connection,*scale);
    auto scale_value=evaluate_native_constant(connection,*scale);
    if (scale_value.type()!=d::LogicalType::INTEGER) throw std::invalid_argument("native round scale must be INTEGER");
    std::vector<c::AnnotatedType> arguments{{expression->child()->data_type(),expression->child()->type_annotations()},{expression->scale()->data_type(),expression->scale()->type_annotations()}};
    auto native=bind_round_template(connection,expression->kind(),arguments[0],scale_value);
    return expression->with_native_definition(c::NodeFactory<RoundDefinition>::make(access, expression->kind(),expression->ansi_enabled(),arguments,expression->scale(),std::move(scale_value),std::move(scale_snapshot),snapshot_native_expression(connection,*native)));
}
d::unique_ptr<d::Expression> restore_native_round(d::Connection &connection,const c::RoundBase &expression) {
    const auto *definition=expression.binding_matches_input()?dynamic_cast<const RoundDefinition *>(expression.function().operator->()):nullptr;
    if (!definition) throw std::invalid_argument("RoundBase requires a valid native definition provider");
    return definition->restore(connection);
}
execution::PlanningBorrow<const c::RoundBase> freeze_native_round_scale(d::Connection &connection,
        const execution::PlanningBorrow<const c::RoundBase> &expression) {
    const auto *definition = expression && expression->binding_matches_input()
        ? dynamic_cast<const RoundDefinition *>(expression->function().operator->()) : nullptr;
    if (!definition) throw std::invalid_argument("RoundBase requires a valid native definition provider");
    // Authenticate the cached kernel/environment, without compiling or
    // evaluating the original scale expression or rebinding its value.
    (void)definition->restore(connection);
    auto access = execution::CurrentAccess::get();
    if (access.cast<const c::Literal>(expression->scale())) return expression;
    auto scale = c::CurrentOrigin::with_origin(expression->scale()->origin(), [&] {
        return c::NodeFactory<c::Literal>::make(access, definition->prepared_scale(),
            expression->scale()->type_annotations());
    });
    auto result = access.cast<const c::RoundBase>(expression->with_new_children({expression->child(), scale}));
    if (!result || !result->binding_matches_input())
        throw std::logic_error("RoundBase cached scale normalization changed the native binding");
    return result;
}
} // namespace lemo
