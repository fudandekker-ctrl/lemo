#include <duckdb/function/scalar/operator_functions.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include "cspark/native_planning/catalyst_arithmetic.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
namespace cspark {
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
bool same_snapshot(const NativeExpressionSnapshot &a, const NativeExpressionSnapshot &b) {
    return a.version == b.version && a.build == b.build && a.payload == b.payload &&
        a.dialect_compatibility_mode == b.dialect_compatibility_mode &&
        a.properties.type.EqualsIncludingCollation(b.properties.type) && a.properties.foldable == b.properties.foldable &&
        a.properties.consistent == b.properties.consistent && a.properties.volatile_expression == b.properties.volatile_expression &&
        a.properties.can_throw == b.properties.can_throw;
}
class Definition final : public c::NativeUnaryArithmeticDefinition {
public:
    Definition(c::UnaryArithmeticKind kind, c::AnnotatedType argument, NativeExpressionSnapshot snapshot, bool null_intolerant)
        : kind_(kind), argument_(std::move(argument)), result_{snapshot.properties.type,
            snapshot.properties.type.EqualsIncludingCollation(argument_.native_type) ? argument_.annotations : nullptr},
          snapshot_(std::move(snapshot)), null_intolerant_(null_intolerant), name_(name(kind)) {}
    c::UnaryArithmeticKind kind() const override { return kind_; }
    bool fail_on_error() const override { return true; }
    std::vector<c::AnnotatedType> input_types() const override { return {argument_}; }
    const c::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { return name_; }
    // Non-null result proof is not inferred from a system-qualified name.
    // Extensions can provide native definitions; retain conservative NULLability.
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw; }
    bool null_intolerant() const override { return null_intolerant_; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *value = dynamic_cast<const Definition *>(&other);
        return value && kind_ == value->kind_ && argument_ == value->argument_ && result_ == value->result_ &&
            null_intolerant_ == value->null_intolerant_ && same_snapshot(snapshot_, value->snapshot_);
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot_.payload) ^ static_cast<size_t>(kind_); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        auto current = bind_template(connection, kind_, argument_);
        if (current->PropagatesNullValues() != null_intolerant_ || !same_snapshot(snapshot_native_expression(connection, *current), snapshot_))
            throw std::invalid_argument("Native unary arithmetic binding environment changed; rebind the expression");
        return restore_native_expression(connection, snapshot_);
    }
private:
    const c::UnaryArithmeticKind kind_;
    const c::AnnotatedType argument_, result_;
    const NativeExpressionSnapshot snapshot_;
    const bool null_intolerant_;
    const std::string name_;
};
}
std::shared_ptr<const c::UnaryArithmeticExpression> bind_native_unary_arithmetic(d::Connection &connection,
    const std::shared_ptr<const c::UnaryArithmeticExpression> &expression) {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("unary arithmetic requires resolved child");
    if (!expression->fail_on_error()) throw std::invalid_argument("Spark legacy unary overflow mode requires native engine support");
    if (!c::NativeInputType::numeric_or_interval().accepts_type(expression->child()->data_type()))
        throw std::invalid_argument("unary arithmetic requires prepared numeric or interval input");
    auto prepared = expression;
    c::AnnotatedType argument{expression->child()->data_type(), expression->child()->type_annotations()};
    // DuckDB may widen negation of an actual minimum-value integer literal.
    // Publish that preparation as LP Cast, then freeze a value-free slot tree.
    if (expression->kind() == c::UnaryArithmeticKind::Minus) {
        if (const auto *literal = dynamic_cast<const c::Literal *>(expression->child().get())) {
            auto probe = bind_template(connection, expression->kind(), argument, literal);
            if (!probe->GetReturnType().EqualsIncludingCollation(argument.native_type)) {
                CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
                auto cast = compiler.bind_cast(std::make_shared<c::Cast>(expression->child(), probe->GetReturnType()));
                prepared = std::dynamic_pointer_cast<const c::UnaryArithmeticExpression>(expression->with_new_children({cast}));
            }
        }
    }
    const c::AnnotatedType prepared_argument{prepared->child()->data_type(), prepared->child()->type_annotations()};
    auto native = bind_template(connection, prepared->kind(), prepared_argument);
    auto definition = std::make_shared<Definition>(prepared->kind(), prepared_argument, snapshot_native_expression(connection, *native), native->PropagatesNullValues());
    return prepared->with_native_definition(std::move(definition));
}
d::unique_ptr<d::Expression> restore_native_unary_arithmetic(d::Connection &connection, const c::UnaryArithmeticExpression &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const Definition *>(expression.function().get()) : nullptr;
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
    }
    throw std::invalid_argument("invalid binary arithmetic kind");
}
d::unique_ptr<d::Expression> bind_binary_template(d::Connection &connection, c::BinaryArithmeticKind kind,
    d::vector<d::unique_ptr<d::Expression>> arguments, bool type_only = false) {
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto functions = [&] {
            switch (kind) {
            case c::BinaryArithmeticKind::Add: return d::OperatorAddFun::GetFunctions();
            case c::BinaryArithmeticKind::Subtract: return d::OperatorSubtractFun::GetFunctions();
            case c::BinaryArithmeticKind::Multiply: return d::OperatorMultiplyFun::GetFunctions();
            case c::BinaryArithmeticKind::Divide:
                if (!type_only && (d::Settings::Get<d::IeeeFloatingPointOpsSetting>(*connection.context) ||
                    !d::Settings::Get<d::ErrorOnDivisionByZeroSetting>(*connection.context)))
                    throw std::invalid_argument("native Divide requires ieee_floating_point_ops=false and error_on_division_by_zero=true");
                return d::OperatorFloatDivideFun::GetFunctions();
            case c::BinaryArithmeticKind::IntegralDivide:
                if (!type_only && !d::Settings::Get<d::ErrorOnDivisionByZeroSetting>(*connection.context))
                    throw std::invalid_argument("native IntegralDivide requires error_on_division_by_zero=true");
                return d::OperatorIntegerDivideFun::GetFunctions();
            }
            throw std::invalid_argument("invalid binary arithmetic kind");
        }();
        d::FunctionBinder binder(*connection.context); d::ErrorData error;
        auto index = binder.BindFunction(binary_name(kind), functions, arguments, {}, error);
        if (!index.IsValid()) {
            if (type_only) {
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
        prototype.SetName(binary_name(kind));
        result = binder.BindScalarFunction(prototype, std::move(arguments), true);
    });
    return result;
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
public:
    BinaryDefinition(c::BinaryArithmeticKind kind, std::vector<c::AnnotatedType> arguments,
        std::vector<c::AnnotatedType> original_types, std::vector<std::optional<d::Value>> literals,
        std::vector<NativeExpressionSnapshot> probes, NativeExpressionSnapshot snapshot, bool null_intolerant)
        : kind_(kind), arguments_(std::move(arguments)), original_types_(std::move(original_types)), literals_(std::move(literals)),
          probes_(std::move(probes)), result_(snapshot.properties.type),
          snapshot_(std::move(snapshot)), null_intolerant_(null_intolerant), name_(binary_name(kind)) {}
    c::BinaryArithmeticKind kind() const override { return kind_; }
    c::EvalMode eval_mode() const override { return c::EvalMode::Ansi; }
    bool accepts_inputs(const c::Expression::Children &children) const override {
        if (children.size() != 2) return false;
        for (size_t i = 0; i < 2; ++i) {
            auto original = children[i];
            if (!original_types_[i].native_type.EqualsIncludingCollation(arguments_[i].native_type)) {
                const auto *cast = dynamic_cast<const c::Cast *>(original.get());
                if (!cast || cast->is_try_cast() || !cast->binding_matches_input()) return false;
                original = cast->child();
            }
            if (!(c::AnnotatedType{original->data_type(), original->type_annotations()} == original_types_[i])) return false;
            if (literals_[i]) {
                const auto *literal = dynamic_cast<const c::Literal *>(original.get());
                if (!literal || !d::Value::NotDistinctFrom(literal->value(), *literals_[i])) return false;
            }
        }
        return true;
    }
    std::vector<c::AnnotatedType> input_types() const override { return arguments_; }
    const c::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { return name_; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw; }
    bool null_intolerant() const override { return null_intolerant_; }
    bool can_commute() const override {
        const auto &type = arguments_[0].native_type;
        return (kind_ == c::BinaryArithmeticKind::Add || kind_ == c::BinaryArithmeticKind::Multiply) && arguments_[0] == arguments_[1] && original_types_[0] == original_types_[1] && !type.HasAlias() &&
            (type.IsIntegral() || type.id() == d::LogicalTypeId::DECIMAL) && !probes_[0].properties.foldable && !probes_[1].properties.foldable;
    }
    bool can_reassociate() const override { return false; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *value = dynamic_cast<const BinaryDefinition *>(&other);
        if (!value || kind_ != value->kind_ || arguments_ != value->arguments_ || original_types_ != value->original_types_ || !(result_ == value->result_) ||
            null_intolerant_ != value->null_intolerant_ || !same_snapshot(snapshot_, value->snapshot_) || probes_.size() != value->probes_.size()) return false;
        for (size_t i = 0; i < probes_.size(); ++i) if (!same_snapshot(probes_[i], value->probes_[i])) return false;
        return true;
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot_.payload) ^ static_cast<size_t>(kind_); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        d::vector<d::unique_ptr<d::Expression>> probes;
        for (const auto &snapshot : probes_) probes.push_back(restore_native_expression(connection, snapshot));
        auto current = bind_binary_template(connection, kind_, std::move(probes));
        normalize_binary(*current, arguments_);
        if (current->PropagatesNullValues() != null_intolerant_ || !same_snapshot(snapshot_native_expression(connection, *current), snapshot_))
            throw std::invalid_argument("Native binary arithmetic binding environment changed; rebind the expression");
        auto restored = restore_native_expression(connection, snapshot_);
        auto &a = binary_function(*current), &b = binary_function(*restored);
        // Decimal deserialization intentionally clears the statistics callback;
        // check the actual calculation and NULL contracts, not that callback.
        auto a_callbacks = a.Function().GetCallbacks(), b_callbacks = b.Function().GetCallbacks();
        a_callbacks.statistics = nullptr; b_callbacks.statistics = nullptr;
        if (!(a_callbacks == b_callbacks) || !(a.Function().GetProperties() == b.Function().GetProperties()))
            throw std::invalid_argument("Native binary arithmetic restored kernel changed");
        return restored;
    }
private:
    const c::BinaryArithmeticKind kind_;
    const std::vector<c::AnnotatedType> arguments_, original_types_;
    const std::vector<std::optional<d::Value>> literals_;
    const std::vector<NativeExpressionSnapshot> probes_;
    const c::AnnotatedType result_;
    const NativeExpressionSnapshot snapshot_;
    const bool null_intolerant_;
    const std::string name_;
};
}
std::optional<std::vector<c::AnnotatedType>> native_binary_arithmetic_input_types(d::Connection &connection,
    c::BinaryArithmeticKind kind, d::vector<d::unique_ptr<d::Expression>> probes) {
    if (probes.size() != 2 || !probes[0] || !probes[1]) throw std::invalid_argument("native binary input probe requires two operands");
    auto native = bind_binary_template(connection, kind, std::move(probes), true);
    if (!native) return {};
    const auto &function = binary_function(*native);
    return std::vector<c::AnnotatedType>{c::AnnotatedType(function.GetChildren()[0]->GetReturnType()),
        c::AnnotatedType(function.GetChildren()[1]->GetReturnType())};
}
std::shared_ptr<const c::BinaryArithmetic> bind_native_binary_arithmetic(d::Connection &connection,
    const std::shared_ptr<const c::BinaryArithmetic> &expression) {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("binary arithmetic requires resolved inputs");
    if (expression->eval_mode() != c::EvalMode::Ansi) throw std::invalid_argument("Spark legacy/TRY binary arithmetic requires native engine support");
    if (expression->kind() == c::BinaryArithmeticKind::Divide) {
        for (const auto &child : expression->children())
            if (child->data_type() != d::LogicalType::DOUBLE || child->type_annotations())
                throw std::invalid_argument("native Divide requires qualified unannotated DOUBLE inputs");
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
        const auto *constant = dynamic_cast<const c::Literal *>(child.get());
        literals.push_back(constant ? std::optional<d::Value>(constant->value()) : std::nullopt);
        if (!expression->input_type().accepts_type(child->data_type())) throw std::invalid_argument("binary arithmetic requires prepared source input family");
        if (const auto *literal = dynamic_cast<const c::Literal *>(child.get())) probes.push_back(d::make_uniq<d::BoundConstantExpression>(literal->value()));
        else probes.push_back(d::make_uniq<d::BoundReferenceExpression>(child->data_type(), i));
        probe_snapshots.push_back(snapshot_native_expression(connection, *probes.back()));
    }
    auto native = bind_binary_template(connection, expression->kind(), std::move(probes));
    if (expression->kind() == c::BinaryArithmeticKind::Divide && native->GetReturnType() != d::LogicalType::DOUBLE)
        throw std::invalid_argument("native Divide result differs from DOUBLE contract");
    if (expression->kind() == c::BinaryArithmeticKind::IntegralDivide && native->GetReturnType() != d::LogicalType::BIGINT)
        throw std::invalid_argument("native IntegralDivide result differs from BIGINT contract");
    const auto &function = binary_function(*native);
    c::Expression::Children children = expression->children();
    CatalystExpressionCompiler compiler(connection, c::AttributeSeq({}));
    std::vector<c::AnnotatedType> arguments;
    for (size_t i = 0; i < 2; ++i) {
        const auto target = function.GetChildren()[i]->GetReturnType();
        if (!children[i]->data_type().EqualsIncludingCollation(target)) children[i] = compiler.bind_cast(std::make_shared<c::Cast>(children[i], target));
        arguments.emplace_back(children[i]->data_type(), children[i]->type_annotations());
    }
    normalize_binary(*native, arguments);
    auto definition = std::make_shared<BinaryDefinition>(expression->kind(), arguments, std::move(original_types), std::move(literals), std::move(probe_snapshots),
        snapshot_native_expression(connection, *native), native->PropagatesNullValues());
    auto prepared = std::dynamic_pointer_cast<const c::BinaryArithmetic>(expression->with_new_children(children));
    return prepared->with_native_definition(std::move(definition));
}
d::unique_ptr<d::Expression> restore_native_binary_arithmetic(d::Connection &connection, const c::BinaryArithmetic &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const BinaryDefinition *>(expression.function().get()) : nullptr;
    if (!definition) throw std::invalid_argument("binary arithmetic requires a valid native definition provider");
    return definition->restore(connection);
}
d::unique_ptr<d::Expression> bind_native_date_days(d::Connection &connection, bool subtract,
    d::unique_ptr<d::Expression> start_date, d::unique_ptr<d::Expression> days) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(std::move(start_date));
    arguments.push_back(std::move(days));
    auto result = bind_binary_template(connection, subtract ? c::BinaryArithmeticKind::Subtract : c::BinaryArithmeticKind::Add,
        std::move(arguments));
    if (!result->GetReturnType().EqualsIncludingCollation(d::LogicalType::DATE) || !result->PropagatesNullValues())
        throw std::invalid_argument("native date-days function result/NULL contract differs");
    return result;
}
} // namespace cspark
