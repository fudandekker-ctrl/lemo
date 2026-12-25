#include "expression_comparison.hpp"
#include "numeric_resolution.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/function/scalar/operator_functions.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/duckdb/expression_definition.hpp"
#include "lemo/catalyst/expressions/literal.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
namespace lemo {
namespace c = catalyst;
namespace d = duckdb;
namespace {
const char *name(c::UnaryArithmeticKind kind) {
    switch (kind) { case c::UnaryArithmeticKind::Minus: return "-"; case c::UnaryArithmeticKind::Abs: return "abs"; }
    throw std::invalid_argument("invalid unary arithmetic kind");
}
d::unique_ptr<d::Expression> bind_template(d::Connection &connection, c::UnaryArithmeticKind kind,
    const c::AnnotatedType &argument, const c::Literal *literal = nullptr) {
    d::vector<d::unique_ptr<d::Expression>> slots;
    if (literal) slots.push_back(d::make_uniq<d::BoundConstantExpression>(literal->value()));
    else slots.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type, 0));
    return bind_native_scalar(connection, "main", name(kind), std::move(slots));
}
class Definition final : public c::NativeUnaryArithmeticDefinition {
    using Fields = c::PlanningFields<c::UnaryArithmeticKind, c::QualifiedNative<c::AnnotatedType>,
        c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, bool, std::string>;
    struct GCArgs {
        Fields fields;
        explicit GCArgs(Fields &&f) noexcept : fields(std::move(f)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; };
    friend struct c::NodeFactory<Definition>;
    static Prepared prepare(c::PlanningOwnerAccess &, c::UnaryArithmeticKind kind, c::AnnotatedType argument,
                            NativeExpressionSnapshot snapshot, bool null_intolerant) {
        c::AnnotatedType result{snapshot.properties.type,
            snapshot.properties.type.EqualsIncludingCollation(argument.native_type) ? argument.annotations : nullptr};
        auto debug_name = name(kind);
        Fields fields(std::make_tuple(kind, c::qualify_native(std::move(argument)), c::qualify_native(std::move(result)),
            c::qualify_native(std::move(snapshot)), null_intolerant, std::move(debug_name)));
        return {GCArgs(std::move(fields))};
    }
public:
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : c::NativeUnaryArithmeticDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeUnaryArithmeticDefinition::Trace(v); fields_.Trace(v); }
    c::UnaryArithmeticKind kind() const override { return stored_kind(); }
    bool fail_on_error() const override { return true; }
    std::vector<c::AnnotatedType> input_types() const override { return {stored_argument()}; }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override { return stored_name(); }
    // Non-null result proof is not inferred from a system-qualified name.
    // Extensions can provide native definitions; retain conservative NULLability.
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    bool throwable() const override { return stored_snapshot().properties.can_throw; }
    bool null_intolerant() const override { return stored_null_intolerant(); }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *value = dynamic_cast<const Definition *>(&other);
        return value && stored_kind() == value->stored_kind() && stored_argument() == value->stored_argument() && stored_result() == value->stored_result() &&
            stored_null_intolerant() == value->stored_null_intolerant() && binding_detail::same_snapshot(stored_snapshot(), value->stored_snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(stored_snapshot().payload) ^ static_cast<size_t>(stored_kind()); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        auto current = bind_template(connection, stored_kind(), stored_argument());
        if (current->PropagatesNullValues() != stored_null_intolerant() || !binding_detail::same_snapshot(snapshot_native_expression(connection, *current), stored_snapshot()))
            throw std::invalid_argument("Native unary arithmetic binding environment changed; rebind the expression");
        return restore_native_expression(connection, stored_snapshot());
    }
private:
    const Fields fields_;
    c::UnaryArithmeticKind stored_kind() const { return fields_.get<0>(); }
    const c::AnnotatedType &stored_argument() const { return fields_.get<1>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<2>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<3>().get(); }
    bool stored_null_intolerant() const { return fields_.get<4>(); }
    const std::string &stored_name() const { return fields_.get<5>(); }
};
}
c::PlanningBorrow<const c::UnaryArithmeticExpression> bind_native_unary_arithmetic(d::Connection &connection,
    const c::PlanningBorrow<const c::UnaryArithmeticExpression> &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("unary arithmetic requires resolved child");
    if (!expression->fail_on_error()) throw std::invalid_argument("Spark legacy unary overflow mode requires native engine support");
    if (!c::NativeInputType::numeric_or_interval().accepts_type(expression->child()->data_type()))
        throw std::invalid_argument("unary arithmetic requires prepared numeric or interval input");
    auto prepared = expression;
    c::AnnotatedType argument{expression->child()->data_type(), expression->child()->type_annotations()};
    // DuckDB may widen negation of an actual minimum-value integer literal.
    // Publish that preparation as LP Cast, then freeze a value-free slot tree.
    if (expression->kind() == c::UnaryArithmeticKind::Minus) {
        if (const auto *literal = dynamic_cast<const c::Literal *>(expression->child().operator->())) {
            auto probe = bind_template(connection, expression->kind(), argument, literal);
            if (!probe->GetReturnType().EqualsIncludingCollation(argument.native_type)) {
                CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
                auto cast = compiler.bind_cast(c::NodeFactory<c::Cast>::make(access, expression->child(), probe->GetReturnType()));
                prepared = access.cast<const c::UnaryArithmeticExpression>(expression->with_new_children({cast}));
            }
        }
    }
    const c::AnnotatedType prepared_argument{prepared->child()->data_type(), prepared->child()->type_annotations()};
    auto native = bind_template(connection, prepared->kind(), prepared_argument);
    auto definition = c::NodeFactory<Definition>::make(access, prepared->kind(), prepared_argument, snapshot_native_expression(connection, *native), native->PropagatesNullValues());
    return prepared->with_native_definition(std::move(definition));
}
d::unique_ptr<d::Expression> restore_native_unary_arithmetic(d::Connection &connection, const c::UnaryArithmeticExpression &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const Definition *>(expression.function().operator->()) : nullptr;
    if (!definition) throw std::invalid_argument("unary arithmetic requires a valid native definition provider");
    return definition->restore(connection);
}
namespace {
const char *binary_name(c::BinaryArithmeticKind kind) {
    switch (kind) {
    case c::BinaryArithmeticKind::Add: return "+";
    case c::BinaryArithmeticKind::Subtract: return "-";
    case c::BinaryArithmeticKind::Multiply: return "*";
    case c::BinaryArithmeticKind::IntegralDivide: return "//";
    case c::BinaryArithmeticKind::Divide: return "/";
    case c::BinaryArithmeticKind::Remainder: return "%";
    case c::BinaryArithmeticKind::BitwiseAnd: return "&";
    case c::BinaryArithmeticKind::BitwiseOr: return "|";
    case c::BinaryArithmeticKind::BitwiseXor: return "xor";
    }
    throw std::invalid_argument("invalid binary arithmetic kind");
}
void require_integral_division_mode(d::Connection &connection) {
    if (!d::Settings::Get<d::ErrorOnDivisionByZeroSetting>(*connection.context))
        throw std::invalid_argument("native IntegralDivide requires error_on_division_by_zero=true");
}
// DuckDB 2.0.0 arithmetic.cpp: BindDivisionByZero, BindBinaryFloatingPoint
// and DecimalModuloResolveTypes. Inspect the selected overload BEFORE type
// resolution: a DECIMAL fallback to DOUBLE still uses checked zero handling.
// NONE and SPARK share these callbacks. Dialect remains in the snapshot.
NativeScalarKernel numeric_kernel(d::Connection &connection, c::BinaryArithmeticKind kind,
        const d::ScalarFunction &prototype) {
    using K = NativeScalarKernel;
    if (kind != c::BinaryArithmeticKind::Remainder && kind != c::BinaryArithmeticKind::Divide &&
            kind != c::BinaryArithmeticKind::IntegralDivide) return K::Template;
    const auto &type = prototype.GetSignature().GetReturnType();
    const bool strict = d::Settings::Get<d::ErrorOnDivisionByZeroSetting>(*connection.context);
    if (type.id() == d::LogicalTypeId::DECIMAL) return strict ? K::DecimalError : K::DecimalNull;
    if (type.id() == d::LogicalTypeId::FLOAT || type.id() == d::LogicalTypeId::DOUBLE) {
        if (kind != c::BinaryArithmeticKind::IntegralDivide &&
                d::Settings::Get<d::IeeeFloatingPointOpsSetting>(*connection.context)) return K::FloatingIEEE;
        return strict ? K::FloatingError : K::FloatingNull;
    }
    if (type.IsIntegral()) return strict ? K::IntegralError : K::IntegralNull;
    return K::Template; // e.g. INTERVAL division outside the numeric domain
}

// ScalarFunctionCallbacks::operator== omits the two execution callbacks.
// Pinned division/modulo overloads install a plain function pointer at bind
// time. Compare addresses only between local functions in this process.
bool same_execution(const d::ScalarFunctionCallbacks &left, const d::ScalarFunctionCallbacks &right) {
    using Execute = void (*)(d::DataChunk &, d::ExpressionState &, d::Vector &);
    const auto a = left.function.target<Execute>();
    const auto b = right.function.target<Execute>();
    return a && b && *a && *a == *b && left.select_function == right.select_function;
}

enum class BinaryUse { Operator, TypeProbe, Scalar };
binding_detail::ResolvedScalar resolve_binary(d::Connection &connection, c::BinaryArithmeticKind kind,
        d::vector<d::unique_ptr<d::Expression>> arguments, BinaryUse use = BinaryUse::Operator,
        const std::string &scalar_name = {}) {
    binding_detail::ResolvedScalar result{nullptr, NativeScalarKernel::Template};
    connection.context->RunFunctionInTransaction([&] {
        auto functions = [&] {
            switch (kind) {
            case c::BinaryArithmeticKind::Add: return d::OperatorAddFun::GetFunctions();
            case c::BinaryArithmeticKind::Subtract: return d::OperatorSubtractFun::GetFunctions();
            case c::BinaryArithmeticKind::Multiply: return d::OperatorMultiplyFun::GetFunctions();
            case c::BinaryArithmeticKind::Remainder: return d::OperatorModuloFun::GetFunctions();
            case c::BinaryArithmeticKind::BitwiseAnd:
            case c::BinaryArithmeticKind::BitwiseOr:
            case c::BinaryArithmeticKind::BitwiseXor:
                // Pin lookup to the system builtin set, not the user's search
                // path. Preserve native signatures/bind state for restoration.
                return d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
                    d::QualifiedName("system", "main", d::Identifier(binary_name(kind)))).functions;
            case c::BinaryArithmeticKind::Divide:
                return d::OperatorFloatDivideFun::GetFunctions();
            case c::BinaryArithmeticKind::IntegralDivide:
                if (use == BinaryUse::Operator) require_integral_division_mode(connection);
                return d::OperatorIntegerDivideFun::GetFunctions();
            }
            throw std::invalid_argument("invalid binary arithmetic kind");
        }();
        d::FunctionBinder binder(*connection.context); d::ErrorData error;
        auto index = binder.BindFunction(binary_name(kind), functions, arguments, {}, error);
        if (!index.IsValid()) {
            if (use == BinaryUse::TypeProbe) {
                d::vector<d::LogicalType> types;
                for (const auto &argument : arguments)
                    types.push_back(d::ExpressionBinder::GetExpressionReturnType(*argument));
                bool has_candidate = false;
                for (const auto &function : functions.functions) {
                    if (d::FunctionOverloads::Cost(connection.context.get(), *function, types, {}).IsValid()) {
                        has_candidate = true;
                        break;
                    }
                }
                // Invalid selection also represents ambiguity. Only a native
                // proof that every candidate is ineligible grants None.
                if (!has_candidate) return;
            }
            error.Throw();
        }
        auto prototype = *functions.GetFunctionByOffset(index.GetIndex());
        if (use == BinaryUse::Scalar) {
            // Preserve scalar catalog lookup, including aliases and implicit
            // casts. A matching spelling alone cannot certify a built-in.
            auto &entry = d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
                d::QualifiedName("system", "main", d::Identifier(scalar_name)));
            const auto selected = binder.BindFunction(entry.name, entry.functions, arguments, {}, error);
            if (!selected.IsValid()) error.Throw();
            const auto &actual = entry.functions.GetFunctionByOffset(selected.GetIndex());
            if (!entry.internal || !(actual->GetCallbacks() == prototype.GetCallbacks()) ||
                    actual->GetCallbacks().function || prototype.GetCallbacks().function ||
                    actual->GetSelectCallback() != prototype.GetSelectCallback() ||
                    !(actual->GetProperties() == prototype.GetProperties()) ||
                    !actual->GetSignature().IsSameOverload(prototype.GetSignature()))
                throw std::invalid_argument("numeric scalar requires the selected native builtin");
            // Only typed argument slots arrive here. Bind the authenticated
            // overload directly, without looking it up again by spelling.
            result.expression = binder.BindScalarFunction(actual, std::move(arguments), false);
        } else {
            prototype.SetName(binary_name(kind));
            result.expression = binder.BindScalarFunction(prototype, std::move(arguments), true);
        }
        result.kernel = numeric_kernel(connection, kind, prototype);
    });
    return result;
}
d::unique_ptr<d::Expression> bind_binary_template(d::Connection &connection, c::BinaryArithmeticKind kind,
        d::vector<d::unique_ptr<d::Expression>> arguments) {
    return resolve_binary(connection, kind, std::move(arguments)).expression;
}
d::BoundFunctionExpression &binary_function(d::Expression &expression) {
    auto *function = dynamic_cast<d::BoundFunctionExpression *>(&expression);
    if (!function || function->GetChildren().size() != 2) throw std::invalid_argument("native binary arithmetic requires a binary function tree");
    return *function;
}
void normalize_binary(d::Expression &expression, const std::vector<c::AnnotatedType> &arguments) {
    auto &function = binary_function(expression);
    for (size_t i = 0; i < 2; ++i) {
        if (!function.GetChildren()[i]->GetReturnType().EqualsIncludingCollation(arguments[i].native_type))
            throw std::invalid_argument("native binary arithmetic prepared argument changed");
        function.GetChildrenMutable()[i] = d::make_uniq<d::BoundReferenceExpression>(arguments[i].native_type, i);
    }
}
class BinaryDefinition final : public c::NativeBinaryArithmeticDefinition {
    using Fields = c::PlanningFields<c::BinaryArithmeticKind, c::QualifiedNative<std::vector<c::AnnotatedType>>,
        c::QualifiedNative<std::vector<c::AnnotatedType>>, c::QualifiedNative<std::vector<std::optional<d::Value>>>,
        c::QualifiedNative<std::vector<NativeExpressionSnapshot>>, c::QualifiedNative<c::AnnotatedType>,
        c::QualifiedNative<NativeExpressionSnapshot>, bool, std::string, c::EvalMode, bool, bool, NativeScalarKernel>;
    struct GCArgs {
        Fields fields;
        explicit GCArgs(Fields &&f) noexcept : fields(std::move(f)) {}
        GCArgs(GCArgs &&) noexcept = default;
        GCArgs(const GCArgs &) = delete;
    };
    struct Prepared { GCArgs args; };
    friend struct c::NodeFactory<BinaryDefinition>;
    static Prepared prepare(c::PlanningOwnerAccess &, c::BinaryArithmeticKind kind, std::vector<c::AnnotatedType> arguments,
        std::vector<c::AnnotatedType> original_types, std::vector<std::optional<d::Value>> literals,
        std::vector<NativeExpressionSnapshot> probes, NativeExpressionSnapshot snapshot, bool null_intolerant, c::EvalMode mode, bool ieee, bool zero_error, NativeScalarKernel kernel) {
        c::AnnotatedType result(snapshot.properties.type);
        auto debug_name = binary_name(kind);
        Fields fields(std::make_tuple(kind, c::qualify_native(std::move(arguments)), c::qualify_native(std::move(original_types)),
            c::qualify_native(std::move(literals)), c::qualify_native(std::move(probes)), c::qualify_native(std::move(result)),
            c::qualify_native(std::move(snapshot)), null_intolerant, std::move(debug_name), mode, ieee, zero_error, kernel));
        return {GCArgs(std::move(fields))};
    }
public:
    BinaryDefinition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : c::NativeBinaryArithmeticDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeBinaryArithmeticDefinition::Trace(v); fields_.Trace(v); }
    NativeScalarKernel kernel() const { return fields_.get<12>(); }
    c::BinaryArithmeticKind kind() const override { return stored_kind(); }
    c::EvalMode eval_mode() const override { return stored_mode(); }
    bool accepts_inputs(const c::Expression::Children &children) const override {
        if (children.size() != 2) return false;
        for (size_t i = 0; i < 2; ++i) {
            auto original = children[i];
            if (!stored_original_types()[i].native_type.EqualsIncludingCollation(stored_arguments()[i].native_type)) {
                const auto *cast = dynamic_cast<const c::Cast *>(original.operator->());
                if (!cast || cast->is_try_cast() || !cast->binding_matches_input()) return false;
                original = cast->child();
            }
            if (!(c::AnnotatedType{original->data_type(), original->type_annotations()} == stored_original_types()[i])) return false;
            if (stored_literals()[i]) {
                const auto *literal = dynamic_cast<const c::Literal *>(original.operator->());
                if (!literal || !d::Value::NotDistinctFrom(literal->value(), *stored_literals()[i])) return false;
            }
        }
        return true;
    }
    std::vector<c::AnnotatedType> input_types() const override { return stored_arguments(); }
    const c::AnnotatedType &result_type() const override { return stored_result(); }
    const std::string &debug_name() const override { return stored_name(); }
    bool deterministic() const override { return stored_snapshot().properties.consistent && !stored_snapshot().properties.volatile_expression; }
    bool throwable() const override { return stored_snapshot().properties.can_throw; }
    bool null_intolerant() const override { return stored_null_intolerant(); }
    bool can_commute() const override {
        const auto &type = stored_arguments()[0].native_type;
        return (stored_kind() == c::BinaryArithmeticKind::Add || stored_kind() == c::BinaryArithmeticKind::Multiply ||
            c::is_bitwise_arithmetic(stored_kind())) && stored_arguments()[0] == stored_arguments()[1] && stored_original_types()[0] == stored_original_types()[1] && !type.HasAlias() &&
            (type.IsIntegral() || type.id() == d::LogicalTypeId::DECIMAL) && !stored_probes()[0].properties.foldable && !stored_probes()[1].properties.foldable;
    }
    bool can_reassociate() const override { return false; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *value = dynamic_cast<const BinaryDefinition *>(&other);
        if (!value || kernel() != value->kernel() || fields_.get<10>()!=value->fields_.get<10>() || fields_.get<11>()!=value->fields_.get<11>() || stored_kind() != value->stored_kind() || stored_mode() != value->stored_mode() || stored_arguments() != value->stored_arguments() || stored_original_types() != value->stored_original_types() || !(stored_result() == value->stored_result()) ||
            stored_null_intolerant() != value->stored_null_intolerant() || !binding_detail::same_snapshot(stored_snapshot(), value->stored_snapshot()) || stored_probes().size() != value->stored_probes().size()) return false;
        for (size_t i = 0; i < stored_probes().size(); ++i) if (!binding_detail::same_snapshot(stored_probes()[i], value->stored_probes()[i])) return false;
        return true;
    }
    size_t hash_code() const override {
        return std::hash<std::string>{}(stored_snapshot().payload) ^ static_cast<size_t>(stored_kind()) ^
            (static_cast<size_t>(stored_mode()) << 8) ^ (static_cast<size_t>(fields_.get<10>()) << 16) ^
            (static_cast<size_t>(fields_.get<11>()) << 17) ^ (static_cast<size_t>(kernel()) << 18);
    }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        // Reject an unsupported mode before restoring any argument snapshots.
        if (stored_kind() == c::BinaryArithmeticKind::IntegralDivide) require_integral_division_mode(connection);
        if((stored_kind()==c::BinaryArithmeticKind::Remainder || stored_kind()==c::BinaryArithmeticKind::Divide) &&
                (d::Settings::Get<d::IeeeFloatingPointOpsSetting>(*connection.context)!=fields_.get<10>() ||
                 d::Settings::Get<d::ErrorOnDivisionByZeroSetting>(*connection.context)!=fields_.get<11>()))
            throw std::invalid_argument(stored_kind()==c::BinaryArithmeticKind::Divide ?
                "Divide native settings changed; rebinding required" : "Remainder native settings changed; rebinding required");
        d::vector<d::unique_ptr<d::Expression>> probes;
        for (const auto &snapshot : stored_probes()) probes.push_back(restore_native_expression(connection, snapshot));
        auto selected = resolve_binary(connection, stored_kind(), std::move(probes));
        if (selected.kernel != kernel()) throw std::invalid_argument("native binary implementation changed");
        auto &current = selected.expression;
        normalize_binary(*current, stored_arguments());
        if (current->PropagatesNullValues() != stored_null_intolerant() || !binding_detail::same_snapshot(snapshot_native_expression(connection, *current), stored_snapshot()))
            throw std::invalid_argument("Native binary arithmetic binding environment changed; rebind the expression");
        auto restored = restore_native_expression(connection, stored_snapshot());
        binding_detail::check_numeric_kernel(*current, *restored, selected.kernel);
        return restored;
    }
private:
    const Fields fields_;
    c::BinaryArithmeticKind stored_kind() const { return fields_.get<0>(); }
    const std::vector<c::AnnotatedType> &stored_arguments() const { return fields_.get<1>().get(); }
    const std::vector<c::AnnotatedType> &stored_original_types() const { return fields_.get<2>().get(); }
    const std::vector<std::optional<d::Value>> &stored_literals() const { return fields_.get<3>().get(); }
    const std::vector<NativeExpressionSnapshot> &stored_probes() const { return fields_.get<4>().get(); }
    const c::AnnotatedType &stored_result() const { return fields_.get<5>().get(); }
    const NativeExpressionSnapshot &stored_snapshot() const { return fields_.get<6>().get(); }
    bool stored_null_intolerant() const { return fields_.get<7>(); }
    const std::string &stored_name() const { return fields_.get<8>(); }
    c::EvalMode stored_mode() const { return fields_.get<9>(); }
};
}
namespace binding_detail {
ResolvedScalar resolve_numeric_udf(d::Connection &connection, c::BinaryArithmeticKind kind,
        const std::string &name, d::vector<d::unique_ptr<d::Expression>> arguments) {
    return resolve_binary(connection, kind, std::move(arguments), BinaryUse::Scalar, name);
}
std::optional<NativeScalarSelection> binary_selection(const c::NativeScalarFunction &function) {
    const auto *binary = dynamic_cast<const BinaryDefinition *>(&function);
    if (!binary || binary->kernel() == NativeScalarKernel::Template) return {};
    return NativeScalarSelection{numeric_logical_name(binary->kind()),
        std::string("main.") + binary_name(binary->kind()), binary->kernel()};
}
void check_numeric_kernel(const d::Expression &current, const d::Expression &restored, NativeScalarKernel kernel) {
    const auto *a = dynamic_cast<const d::BoundFunctionExpression *>(&current);
    const auto *b = dynamic_cast<const d::BoundFunctionExpression *>(&restored);
    if (!a || !b || a->GetChildren().size() != 2 || b->GetChildren().size() != 2)
        throw std::invalid_argument("native binary arithmetic requires a binary function tree");
    // DECIMAL deserialization may clear statistics, never the calculation.
    auto left = a->Function().GetCallbacks(), right = b->Function().GetCallbacks();
    left.statistics = nullptr;
    right.statistics = nullptr;
    if (!(left == right) || (kernel != NativeScalarKernel::Template && !same_execution(left, right)) ||
            !(a->Function().GetProperties() == b->Function().GetProperties()))
        throw std::invalid_argument("Native binary arithmetic restored kernel changed");
}
} // namespace binding_detail

d::unique_ptr<d::Expression> bind_native_binary_intrinsic(d::Connection &connection,
        c::BinaryArithmeticKind kind, d::vector<d::unique_ptr<d::Expression>> arguments) {
    if (arguments.size() != 2 || !arguments[0] || !arguments[1])
        throw std::invalid_argument("native binary intrinsic requires two operands");
    return bind_binary_template(connection, kind, std::move(arguments));
}
std::optional<std::vector<c::AnnotatedType>> native_binary_arithmetic_input_types(d::Connection &connection,
    c::BinaryArithmeticKind kind, d::vector<d::unique_ptr<d::Expression>> probes) {
    if (probes.size() != 2 || !probes[0] || !probes[1]) throw std::invalid_argument("native binary input probe requires two operands");
    auto native = resolve_binary(connection, kind, std::move(probes), BinaryUse::TypeProbe).expression;
    if (!native) return {};
    const auto &function = binary_function(*native);
    return std::vector<c::AnnotatedType>{c::AnnotatedType(function.GetChildren()[0]->GetReturnType()),
        c::AnnotatedType(function.GetChildren()[1]->GetReturnType())};
}
c::PlanningBorrow<const c::BinaryArithmetic> bind_native_binary_arithmetic(d::Connection &connection,
    const c::PlanningBorrow<const c::BinaryArithmetic> &expression) {
    auto access = execution::CurrentAccess::get();
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("binary arithmetic requires resolved inputs");
    const bool bitwise = c::is_bitwise_arithmetic(expression->kind());
    if (bitwise && expression->eval_mode() != c::EvalMode::Legacy)
        throw std::invalid_argument("binary bitwise arithmetic requires its fixed LEGACY mode");
    if (!bitwise && expression->eval_mode() != c::EvalMode::Ansi && expression->eval_mode() != c::EvalMode::Try)
        throw std::invalid_argument("Spark legacy binary arithmetic requires native engine support");
    if (expression->eval_mode() == c::EvalMode::Try) {
        if (expression->kind() != c::BinaryArithmeticKind::Add && expression->kind() != c::BinaryArithmeticKind::Subtract &&
            expression->kind() != c::BinaryArithmeticKind::Multiply)
            throw std::invalid_argument("native TRY arithmetic currently requires Add, Subtract or Multiply");
        for (const auto &child : expression->children())
            if (!child->data_type().IsNumeric())
                throw std::invalid_argument("native TRY arithmetic requires prepared numeric inputs");
    }
    if (expression->kind() == c::BinaryArithmeticKind::Divide) {
        const auto width = expression->children()[0]->data_type();
        for (const auto &child : expression->children())
            if ((width != d::LogicalType::FLOAT && width != d::LogicalType::DOUBLE) ||
                    child->data_type() != width || child->type_annotations())
                throw std::invalid_argument("native Divide requires matching unannotated floating-point inputs");
    }
    if (expression->kind() == c::BinaryArithmeticKind::IntegralDivide) {
        // Decimal and the two Spark interval families require separate native
        // qualification. Never silently bind float // or unsigned narrowing.
        for (const auto &child : expression->children())
            if (child->data_type() != d::LogicalType::BIGINT || child->type_annotations())
                throw std::invalid_argument("native IntegralDivide requires qualified unannotated BIGINT inputs");
    }
    d::vector<d::unique_ptr<d::Expression>> probes;
    std::vector<NativeExpressionSnapshot> probe_snapshots;
    std::vector<c::AnnotatedType> original_types;
    std::vector<std::optional<d::Value>> literals;
    for (size_t i = 0; i < 2; ++i) {
        const auto &child = expression->children()[i];
        original_types.emplace_back(child->data_type(), child->type_annotations());
        const auto *constant = dynamic_cast<const c::Literal *>(child.operator->());
        literals.push_back(constant && !bitwise ? std::optional<d::Value>(constant->value()) : std::nullopt);
        if (!expression->input_type().accepts_type(child->data_type())) throw std::invalid_argument("binary arithmetic requires prepared source input family");
        if(expression->kind()==c::BinaryArithmeticKind::Remainder &&
                (!child->data_type().IsComplete() || child->data_type().HasAlias() || child->data_type().HasExtensionInfo() || child->type_annotations()))
            throw std::invalid_argument("Remainder requires plain complete numeric inputs");
        if (bitwise && (child->data_type().HasAlias() || child->data_type().HasExtensionInfo() || child->type_annotations()))
            throw std::invalid_argument("binary bitwise arithmetic requires qualified signed integer inputs");
        // Bitwise operations retain the operand width, including typed
        // literals. Their overload choice never depends on literal values.
        if (constant && !bitwise) probes.push_back(d::make_uniq<d::BoundConstantExpression>(constant->value()));
        else probes.push_back(d::make_uniq<d::BoundReferenceExpression>(child->data_type(), i));
        probe_snapshots.push_back(snapshot_native_expression(connection, *probes.back()));
    }
    auto selected = resolve_binary(connection, expression->kind(), std::move(probes));
    auto &native = selected.expression;
    if (expression->kind() == c::BinaryArithmeticKind::Divide && native->GetReturnType() != expression->children()[0]->data_type())
        throw std::invalid_argument("native Divide result differs from its input width");
    if (expression->kind() == c::BinaryArithmeticKind::IntegralDivide && native->GetReturnType() != d::LogicalType::BIGINT)
        throw std::invalid_argument("native IntegralDivide result differs from BIGINT contract");
    const auto &function = binary_function(*native);
    if (bitwise && (!expression->input_type().accepts_type(native->GetReturnType()) ||
            !function.GetChildren()[0]->GetReturnType().EqualsIncludingCollation(native->GetReturnType()) ||
            !function.GetChildren()[1]->GetReturnType().EqualsIncludingCollation(native->GetReturnType())))
        throw std::invalid_argument("native binary bitwise result differs from prepared operand width");
    c::Expression::Children children(expression->children().begin(), expression->children().end());
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    std::vector<c::AnnotatedType> arguments;
    for (size_t i = 0; i < 2; ++i) {
        const auto target = function.GetChildren()[i]->GetReturnType();
        if (!children[i]->data_type().EqualsIncludingCollation(target)) children[i] = compiler.bind_cast(c::NodeFactory<c::Cast>::make(access, children[i], target));
        arguments.emplace_back(children[i]->data_type(), children[i]->type_annotations());
    }
    normalize_binary(*native, arguments);
    auto definition = c::NodeFactory<BinaryDefinition>::make(access, expression->kind(), arguments, std::move(original_types), std::move(literals), std::move(probe_snapshots),
        snapshot_native_expression(connection, *native), native->PropagatesNullValues(), expression->eval_mode(),
        (expression->kind()==c::BinaryArithmeticKind::Remainder || expression->kind()==c::BinaryArithmeticKind::Divide) && d::Settings::Get<d::IeeeFloatingPointOpsSetting>(*connection.context),
        (expression->kind()==c::BinaryArithmeticKind::Remainder || expression->kind()==c::BinaryArithmeticKind::Divide) && d::Settings::Get<d::ErrorOnDivisionByZeroSetting>(*connection.context), selected.kernel);
    auto prepared = access.cast<const c::BinaryArithmetic>(expression->with_new_children(children));
    return prepared->with_native_definition(std::move(definition));
}
d::unique_ptr<d::Expression> restore_native_binary_arithmetic(d::Connection &connection, const c::BinaryArithmetic &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const BinaryDefinition *>(expression.function().operator->()) : nullptr;
    if (!definition) throw std::invalid_argument("binary arithmetic requires a valid native definition provider");
    auto result=definition->restore(connection);
    if (definition->eval_mode()==c::EvalMode::Try) {
        // This template operates on already-evaluated value slots. The Task
        // compiler must keep evaluation of the real operands outside TRY.
        auto attempt=d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_TRY,result->GetReturnType());
        attempt->GetChildrenMutable().push_back(std::move(result));
        result=std::move(attempt);
    }
    return result;
}
d::unique_ptr<d::Expression> compile_native_remainder(d::Connection &connection,const c::Remainder &expression,
        d::vector<d::unique_ptr<d::Expression>> arguments) {
    auto expected=restore_native_binary_arithmetic(connection,expression);
    const auto types=expression.function()->input_types();
    if(arguments.size()!=2)throw std::invalid_argument("Remainder requires two compiled operands");
    for(size_t i=0;i<2;++i)
        if(!arguments[i] || !arguments[i]->GetReturnType().EqualsIncludingCollation(types[i].native_type))
            throw std::invalid_argument("Remainder compiled operand type changed");
    d::unique_ptr<d::Expression> actual;
    connection.context->RunFunctionInTransaction([&] {
        auto &entry=d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,d::QualifiedName("system","main",d::Identifier("%")));
        if(!entry.internal)throw std::invalid_argument("Remainder requires fixed native builtin");
        const auto fixed=d::OperatorModuloFun::GetFunctions();d::FunctionBinder binder(*connection.context);d::ErrorData error;
        const auto selected=binder.BindFunction(entry.name,entry.functions,arguments,{},error);if(!selected.IsValid())error.Throw();
        const auto wanted=binder.BindFunction(entry.name,fixed,arguments,{},error);if(!wanted.IsValid())error.Throw();
        const auto &a=entry.functions.GetFunctionByOffset(selected.GetIndex());const auto &b=fixed.GetFunctionByOffset(wanted.GetIndex());
        if(!(a->GetCallbacks()==b->GetCallbacks()) || !(a->GetProperties()==b->GetProperties()) || !a->GetSignature().IsSameOverload(b->GetSignature()))
            throw std::invalid_argument("Remainder requires fixed native builtin");
        // This bind applies DuckDB's default constant-NULL pruning before any
        // arithmetic. Keep the frozen kernel: prepared DOUBLE operands can
        // originate from a DECIMAL fallback with different zero/IEEE rules.
        actual=binder.BindScalarFunction(entry,std::move(arguments),error,true);if(!actual)error.Throw();
    });
    if(!actual->GetReturnType().EqualsIncludingCollation(expression.data_type()))
        throw std::invalid_argument("Remainder compiled result domain changed");
    if(const auto *constant=dynamic_cast<const d::BoundConstantExpression *>(actual.get())) {
        if(!constant->GetValue().IsNull())throw std::invalid_argument("Remainder compiled constant changed");
        return actual;
    }
    auto &actual_function=binary_function(*actual);auto &expected_function=binary_function(*expected);
    for(size_t i=0;i<2;++i) {
        if(!actual_function.GetChildren()[i]->GetReturnType().EqualsIncludingCollation(types[i].native_type))
            throw std::invalid_argument("Remainder compiled operand domain changed");
        expected_function.GetChildrenMutable()[i]=std::move(actual_function.GetChildrenMutable()[i]);
    }
    return expected;
}
d::unique_ptr<d::Expression> bind_native_date_days(d::Connection &connection, bool subtract,
    d::unique_ptr<d::Expression> start_date, d::unique_ptr<d::Expression> days) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(std::move(start_date));
    arguments.push_back(std::move(days));
    auto result = bind_binary_template(connection, subtract ? c::BinaryArithmeticKind::Subtract : c::BinaryArithmeticKind::Add,
        std::move(arguments));
    const auto *function = dynamic_cast<const d::BoundFunctionExpression *>(result.get());
    const auto *constant = dynamic_cast<const d::BoundConstantExpression *>(result.get());
    // Check the date-days kernel itself. An operand can legitimately contain
    // a function with special NULL handling, such as date text normalization.
    const bool strict = function && function->Function().GetNullHandling() == d::FunctionNullHandling::DEFAULT_NULL_HANDLING;
    if (!result->GetReturnType().EqualsIncludingCollation(d::LogicalType::DATE) ||
        !(strict || (constant && constant->GetValue().IsNull())))
        throw std::invalid_argument("native date-days function result/NULL contract differs");
    return result;
}
} // namespace lemo
