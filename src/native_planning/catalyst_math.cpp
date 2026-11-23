#include "cspark/native_planning/catalyst_math.hpp"
#include "cspark/duckdb/expression_definition.hpp"
#include "cspark/native_planning/catalyst_expression.hpp"
#include <duckdb/main/client_context.hpp>
#include <duckdb/main/settings.hpp>
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
namespace cspark {
namespace c = catalyst; namespace d = duckdb;
namespace {
bool ieee_mode(d::Connection &connection) {
    bool result = false;
    connection.context->RunFunctionInTransaction([&] { result = d::Settings::Get<d::IeeeFloatingPointOpsSetting>(*connection.context); });
    return result;
}
std::string function_name(c::UnaryMathKind kind) {
    switch (kind) {
    case c::UnaryMathKind::Log: return "ln";
    case c::UnaryMathKind::Signum: return "sign";
    case c::UnaryMathKind::ToDegrees: return "degrees";
    case c::UnaryMathKind::ToRadians: return "radians";
    case c::UnaryMathKind::Rint: return "round_even";
    default: break;
    }
    auto name = std::string(c::unary_math_source_name(kind));
    for (auto &letter : name) if (letter >= 'A' && letter <= 'Z') letter = static_cast<char>(letter + ('a' - 'A'));
    return name;
}
d::unique_ptr<d::Expression> bind_template(d::Connection &connection, c::UnaryMathKind kind, const c::AnnotatedType &argument) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type, 0));
    if (kind == c::UnaryMathKind::Sec || kind == c::UnaryMathKind::Csc) {
        auto denominator = bind_native_scalar(connection, "main", kind == c::UnaryMathKind::Sec ? "cos" : "sin", std::move(arguments));
        d::vector<d::unique_ptr<d::Expression>> division;
        division.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::DOUBLE(1)));
        division.push_back(std::move(denominator));
        return bind_native_scalar(connection, "main", "/", std::move(division));
    }
    if (kind == c::UnaryMathKind::Rint) arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(0)));
    return bind_native_scalar(connection, "main", function_name(kind), std::move(arguments));
}
bool same_snapshot(const NativeExpressionSnapshot &a, const NativeExpressionSnapshot &b) {
    return a.version == b.version && a.build == b.build && a.payload == b.payload &&
        a.dialect_compatibility_mode == b.dialect_compatibility_mode && a.properties.type.EqualsIncludingCollation(b.properties.type) &&
        a.properties.foldable == b.properties.foldable && a.properties.consistent == b.properties.consistent &&
        a.properties.volatile_expression == b.properties.volatile_expression && a.properties.can_throw == b.properties.can_throw;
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
d::unique_ptr<d::Expression> bind_leaf_template(d::Connection &connection, c::LeafMathKind kind) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    if (kind == c::LeafMathKind::EulerNumber) {
        arguments.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::DOUBLE(1)));
        return bind_native_scalar(connection, "main", "exp", std::move(arguments));
    }
    if (kind == c::LeafMathKind::Pi) return bind_native_scalar(connection, "main", "pi", std::move(arguments));
    throw std::invalid_argument("invalid leaf math kind");
}
d::unique_ptr<d::Expression> bind_binary_template(d::Connection &connection, c::BinaryMathKind kind,
    const std::vector<c::AnnotatedType> &arguments, bool natural) {
    d::vector<d::unique_ptr<d::Expression>> children;
    for (size_t i = natural ? 1 : 0; i < arguments.size(); ++i)
        children.push_back(d::make_uniq<d::BoundReferenceExpression>(arguments[i].native_type, i));
    const char *name = nullptr;
    switch (kind) {
    case c::BinaryMathKind::Atan2: name = "atan2"; break;
    case c::BinaryMathKind::Pow: name = "pow"; break;
    case c::BinaryMathKind::Hypot: name = "hypot"; break;
    case c::BinaryMathKind::Logarithm: name = natural ? "ln" : "log"; break;
    }
    if (!name) throw std::invalid_argument("invalid binary math kind");
    return bind_native_scalar(connection, "main", name, std::move(children));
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
public:
    MathDefinition(Kind kind, std::vector<c::AnnotatedType> arguments, NativeExpressionSnapshot snapshot,
        bool ieee, bool nullable, bool natural = false)
        : kind_(kind), arguments_(std::move(arguments)), result_(snapshot.properties.type), snapshot_(std::move(snapshot)),
          ieee_(ieee), natural_(natural), nullable_(nullable), name_("native_math_" + std::to_string(static_cast<int>(kind))) {}
    Kind kind() const override { return kind_; }
    bool natural_log() const { return natural_; }
    bool null_intolerant() const { return true; }
    bool result_nullable() const override { return nullable_; }
    std::vector<c::AnnotatedType> input_types() const override { return arguments_; }
    const c::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { return name_; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition = dynamic_cast<const MathDefinition *>(&other);
        return definition && kind_ == definition->kind_ && arguments_ == definition->arguments_ &&
            ieee_ == definition->ieee_ && natural_ == definition->natural_ && nullable_ == definition->nullable_ && same_snapshot(snapshot_, definition->snapshot_);
    }
    size_t hash_code() const override {
        return std::hash<std::string>{}(snapshot_.payload) ^ (static_cast<size_t>(kind_) << 4) ^
            static_cast<size_t>(ieee_) ^ (static_cast<size_t>(natural_) << 1) ^ (static_cast<size_t>(nullable_) << 2);
    }
    d::unique_ptr<d::Expression> restore(d::Connection &connection, d::unique_ptr<d::Expression> fresh) const {
        if (ieee_mode(connection) != ieee_) throw std::invalid_argument("math IEEE binding environment changed");
        if (math_may_introduce_null(*fresh) != nullable_ || !same_snapshot(snapshot_, snapshot_native_expression(connection, *fresh)))
            throw std::invalid_argument("native math binding environment changed");
        auto restored = restore_native_expression(connection, snapshot_);
        if (!same_kernels(*restored, *fresh)) throw std::invalid_argument("native math kernel changed");
        return restored;
    }
private:
    const Kind kind_;
    const std::vector<c::AnnotatedType> arguments_;
    const c::AnnotatedType result_;
    const NativeExpressionSnapshot snapshot_;
    const bool ieee_, natural_, nullable_;
    const std::string name_;
};
using LeafDefinition = MathDefinition<c::NativeLeafMathDefinition, c::LeafMathKind>;
using BinaryDefinition = MathDefinition<c::NativeBinaryMathDefinition, c::BinaryMathKind>;
d::unique_ptr<d::Expression> bind_factorial_template(d::Connection &connection, const c::AnnotatedType &argument) {
    d::vector<d::unique_ptr<d::Expression>> children;
    children.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type,0));
    return bind_native_scalar(connection,"main","factorial",std::move(children));
}
const char *round_name(c::RoundKind kind) {
    switch (kind) { case c::RoundKind::Round:return "round";case c::RoundKind::BRound:return "round_even"; }
    throw std::invalid_argument("invalid RoundBase kind");
}
d::unique_ptr<d::Expression> bind_round_template(d::Connection &connection,c::RoundKind kind,const c::AnnotatedType &argument,const d::Value &scale) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type,0));
    arguments.push_back(d::make_uniq<d::BoundConstantExpression>(scale));
    auto result=bind_native_scalar(connection,"main",round_name(kind),std::move(arguments));
    // Spark RoundBase evaluates its cached scale before the value child. A
    // typed native NULL contains no reference to the unused value expression.
    if (scale.IsNull()) return d::make_uniq<d::BoundConstantExpression>(d::Value(result->GetReturnType()));
    return result;
}
class RoundDefinition final : public c::NativeRoundDefinition {
public:
    RoundDefinition(c::RoundKind kind,bool ansi,std::vector<c::AnnotatedType> arguments,c::Expression::Ptr scale,d::Value scale_value,
        NativeExpressionSnapshot scale_snapshot,NativeExpressionSnapshot snapshot)
        : kind_(kind),ansi_(ansi),arguments_(std::move(arguments)),scale_(std::move(scale)),scale_value_(std::move(scale_value)),
          scale_snapshot_(std::move(scale_snapshot)),result_(snapshot.properties.type),snapshot_(std::move(snapshot)) {}
    c::RoundKind kind() const override { return kind_; }
    bool ansi_enabled() const override { return ansi_; }
    bool accepts_scale(const c::Expression &scale) const override {
        if (scale.fast_equals(*scale_)) return true;
        const auto *literal=dynamic_cast<const c::Literal *>(&scale);
        return literal && literal->data_type()==d::LogicalType::INTEGER && d::Value::NotDistinctFrom(literal->value(),scale_value_);
    }
    std::vector<c::AnnotatedType> input_types() const override { return arguments_; }
    const c::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { static const std::string round="round",even="round_even";return kind_==c::RoundKind::Round?round:even; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression && scale_snapshot_.properties.consistent && !scale_snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw || scale_snapshot_.properties.can_throw; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition=dynamic_cast<const RoundDefinition *>(&other);
        return definition && kind_==definition->kind_ && ansi_==definition->ansi_ && arguments_==definition->arguments_ &&
            scale_->fast_equals(*definition->scale_) && d::Value::NotDistinctFrom(scale_value_,definition->scale_value_) &&
            same_snapshot(scale_snapshot_,definition->scale_snapshot_) && same_snapshot(snapshot_,definition->snapshot_);
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot_.payload) ^ std::hash<std::string>{}(scale_snapshot_.payload) ^ static_cast<size_t>(kind_) ^ (static_cast<size_t>(ansi_)<<1); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        // The scale is query control state already evaluated once. Rebuilding
        // its original expression here could execute constant bind callbacks
        // again; the Task needs only the cached native INTEGER value.
        auto current=bind_round_template(connection,kind_,arguments_[0],scale_value_);
        if (!same_snapshot(snapshot_,snapshot_native_expression(connection,*current))) throw std::invalid_argument("native round binding environment changed");
        auto restored=restore_native_expression(connection,snapshot_);
        if (!same_kernels(*current,*restored)) throw std::invalid_argument("native round kernel changed");
        return restored;
    }
private:
    const c::RoundKind kind_;
    const bool ansi_;
    const std::vector<c::AnnotatedType> arguments_;
    const c::Expression::Ptr scale_;
    const d::Value scale_value_;
    const NativeExpressionSnapshot scale_snapshot_;
    const c::AnnotatedType result_;
    const NativeExpressionSnapshot snapshot_;
};
const char *encoding_name(c::BinHexKind kind) {
    switch (kind) { case c::BinHexKind::Bin:return "bin";case c::BinHexKind::Hex:return "hex"; }
    throw std::invalid_argument("invalid Bin/Hex kind");
}
d::unique_ptr<d::Expression> bind_encoding_template(d::Connection &connection,c::BinHexKind kind,const c::AnnotatedType &argument) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type,0));
    return bind_native_scalar(connection,"main",encoding_name(kind),std::move(arguments));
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
public:
    EncodingDefinition(c::BinHexKind kind,c::AnnotatedType argument,NativeExpressionSnapshot snapshot,bool nullable,bool null_intolerant)
        : kind_(kind),argument_(std::move(argument)),result_(snapshot.properties.type),snapshot_(std::move(snapshot)),nullable_(nullable),null_intolerant_(null_intolerant) {}
    c::BinHexKind kind() const override { return kind_; }
    std::vector<c::AnnotatedType> input_types() const override { return {argument_}; }
    const c::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { static const std::string bin="bin",hex="hex";return kind_==c::BinHexKind::Bin?bin:hex; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw; }
    bool result_nullable() const override { return nullable_; }
    bool null_intolerant() const override { return null_intolerant_; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition=dynamic_cast<const EncodingDefinition *>(&other);
        return definition && kind_==definition->kind_ && argument_==definition->argument_ && nullable_==definition->nullable_ &&
            null_intolerant_==definition->null_intolerant_ && same_snapshot(snapshot_,definition->snapshot_);
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot_.payload) ^ (static_cast<size_t>(kind_)<<3) ^ static_cast<size_t>(nullable_); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        auto current=bind_encoding_template(connection,kind_,argument_);
        if (encoding_may_introduce_null(*current)!=nullable_ || current->PropagatesNullValues()!=null_intolerant_ ||
            !same_snapshot(snapshot_,snapshot_native_expression(connection,*current))) throw std::invalid_argument("native encoding binding environment changed");
        auto restored=restore_native_expression(connection,snapshot_);
        if (!same_kernels(*current,*restored)) throw std::invalid_argument("native encoding kernel changed");
        return restored;
    }
private:
    const c::BinHexKind kind_;
    const c::AnnotatedType argument_,result_;
    const NativeExpressionSnapshot snapshot_;
    const bool nullable_,null_intolerant_;
};
template<class Node>std::shared_ptr<const Node> bind_encoding(d::Connection &connection,const std::shared_ptr<const Node> &expression,c::BinHexKind kind) {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("Bin/Hex requires resolved child");
    if (!expression->input_types()[0].accepts_type(expression->child()->data_type())) throw std::invalid_argument("Bin/Hex requires native numeric/string/blob input family");
    const c::AnnotatedType argument{expression->child()->data_type(),expression->child()->type_annotations()};
    auto native=bind_encoding_template(connection,kind,argument);
    return expression->with_native_definition(std::make_shared<EncodingDefinition>(kind,argument,snapshot_native_expression(connection,*native),encoding_may_introduce_null(*native),native->PropagatesNullValues()));
}
template<class Node>d::unique_ptr<d::Expression> restore_encoding(d::Connection &connection,const Node &expression,c::BinHexKind kind) {
    const auto *definition=expression.binding_matches_input()?dynamic_cast<const EncodingDefinition *>(expression.function().get()):nullptr;
    if (!definition || definition->kind()!=kind) throw std::invalid_argument("Bin/Hex requires a valid native definition provider");
    return definition->restore(connection);
}
class FactorialDefinition final : public c::NativeScalarFunction {
public:
    FactorialDefinition(c::AnnotatedType argument, NativeExpressionSnapshot snapshot)
        : argument_(std::move(argument)), result_(snapshot.properties.type), snapshot_(std::move(snapshot)) {}
    std::vector<c::AnnotatedType> input_types() const override { return {argument_}; }
    const c::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { static const std::string name="factorial"; return name; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *definition=dynamic_cast<const FactorialDefinition *>(&other);
        return definition && argument_==definition->argument_ && same_snapshot(snapshot_,definition->snapshot_);
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot_.payload); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        auto current=bind_factorial_template(connection,argument_);
        if (!same_snapshot(snapshot_,snapshot_native_expression(connection,*current))) throw std::invalid_argument("native factorial binding environment changed");
        auto restored=restore_native_expression(connection,snapshot_);
        if (!same_kernels(*current,*restored)) throw std::invalid_argument("native factorial kernel changed");
        return restored;
    }
private:
    const c::AnnotatedType argument_,result_;
    const NativeExpressionSnapshot snapshot_;
};
class Definition final : public c::NativeUnaryMathDefinition {
public:
    Definition(c::UnaryMathKind kind, c::AnnotatedType argument, NativeExpressionSnapshot snapshot, bool null_intolerant, bool ieee)
        : kind_(kind), argument_(std::move(argument)), result_(snapshot.properties.type), snapshot_(std::move(snapshot)),
          null_intolerant_(null_intolerant), ieee_(ieee), name_(function_name(kind)) {}
    c::UnaryMathKind kind() const override { return kind_; }
    std::vector<c::AnnotatedType> input_types() const override { return {argument_}; }
    const c::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { return name_; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw; }
    bool null_intolerant() const override { return null_intolerant_; }
    bool equals(const c::NativeScalarFunction &other) const override {
        const auto *value = dynamic_cast<const Definition *>(&other);
        return value && kind_ == value->kind_ && argument_ == value->argument_ && result_ == value->result_ &&
            null_intolerant_ == value->null_intolerant_ && ieee_ == value->ieee_ && same_snapshot(snapshot_, value->snapshot_);
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot_.payload) ^ static_cast<size_t>(kind_) ^ std::hash<bool>{}(ieee_); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        if (ieee_mode(connection) != ieee_) throw std::invalid_argument("Native unary math IEEE binding environment changed; rebind the expression");
        auto current = bind_template(connection, kind_, argument_);
        if (current->PropagatesNullValues() != null_intolerant_ || !same_snapshot(snapshot_native_expression(connection, *current), snapshot_))
            throw std::invalid_argument("Native unary math binding environment changed; rebind the expression");
        auto restored = restore_native_expression(connection, snapshot_);
        if (!same_kernels(*current, *restored)) throw std::invalid_argument("Native unary math restored calculation differs");
        return restored;
    }
private:
    const c::UnaryMathKind kind_;
    const c::AnnotatedType argument_, result_;
    const NativeExpressionSnapshot snapshot_;
    const bool null_intolerant_, ieee_;
    const std::string name_;
};
}
std::shared_ptr<const c::UnaryMathExpression> bind_native_unary_math(d::Connection &connection,
    const std::shared_ptr<const c::UnaryMathExpression> &expression) {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("unary math requires resolved child");
    if (!expression->input_types()[0].accepts_type(expression->child()->data_type())) throw std::invalid_argument("unary math requires prepared numeric input family");
    const c::AnnotatedType argument{expression->child()->data_type(), expression->child()->type_annotations()};
    auto native = bind_template(connection, expression->kind(), argument);
    auto definition = std::make_shared<Definition>(expression->kind(), argument, snapshot_native_expression(connection, *native), native->PropagatesNullValues(), ieee_mode(connection));
    return expression->with_native_definition(std::move(definition));
}
d::unique_ptr<d::Expression> restore_native_unary_math(d::Connection &connection, const c::UnaryMathExpression &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const Definition *>(expression.function().get()) : nullptr;
    if (!definition) throw std::invalid_argument("unary math requires a valid native definition provider");
    return definition->restore(connection);
}
std::shared_ptr<const c::LeafMathExpression> bind_native_leaf_math(d::Connection &connection,
    const std::shared_ptr<const c::LeafMathExpression> &expression) {
    if (!expression) throw std::invalid_argument("leaf math requires expression");
    auto native = bind_leaf_template(connection, expression->kind());
    return expression->with_native_definition(std::make_shared<LeafDefinition>(expression->kind(),
        std::vector<c::AnnotatedType>{}, snapshot_native_expression(connection, *native), ieee_mode(connection), math_may_introduce_null(*native)));
}
d::unique_ptr<d::Expression> restore_native_leaf_math(d::Connection &connection, const c::LeafMathExpression &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const LeafDefinition *>(expression.function().get()) : nullptr;
    if (!definition) throw std::invalid_argument("leaf math requires a valid native definition provider");
    return definition->restore(connection, bind_leaf_template(connection, expression.kind()));
}
std::shared_ptr<const c::BinaryMathExpression> bind_native_binary_math(d::Connection &connection,
    const std::shared_ptr<const c::BinaryMathExpression> &expression) {
    if (!expression) throw std::invalid_argument("binary math requires expression");
    auto prepared = expression;
    for (size_t i = 0; i < prepared->children().size(); ++i) {
        auto leaf = std::dynamic_pointer_cast<const c::LeafMathExpression>(prepared->children()[i]);
        if (leaf && !leaf->resolved()) {
            auto children = prepared->children(); children[i] = bind_native_leaf_math(connection, leaf);
            prepared = std::dynamic_pointer_cast<const c::BinaryMathExpression>(prepared->with_new_children(std::move(children)));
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
    return prepared->with_native_definition(std::make_shared<BinaryDefinition>(prepared->kind(), arguments,
        snapshot_native_expression(connection, *native), ieee_mode(connection), math_may_introduce_null(*native), prepared->natural_log()));
}
d::unique_ptr<d::Expression> restore_native_binary_math(d::Connection &connection, const c::BinaryMathExpression &expression) {
    const auto *definition = expression.binding_matches_input() ? dynamic_cast<const BinaryDefinition *>(expression.function().get()) : nullptr;
    if (!definition) throw std::invalid_argument("binary math requires a valid native definition provider");
    return definition->restore(connection, bind_binary_template(connection, expression.kind(), definition->input_types(), expression.natural_log()));
}
std::shared_ptr<const c::Factorial> bind_native_factorial(d::Connection &connection,
    const std::shared_ptr<const c::Factorial> &expression) {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("Factorial requires resolved child");
    if (!expression->input_types()[0].accepts_type(expression->child()->data_type())) throw std::invalid_argument("Factorial requires native integral input family");
    c::AnnotatedType argument{expression->child()->data_type(),expression->child()->type_annotations()};
    auto native=bind_factorial_template(connection,argument);
    return expression->with_native_definition(std::make_shared<FactorialDefinition>(argument,snapshot_native_expression(connection,*native)));
}
d::unique_ptr<d::Expression> restore_native_factorial(d::Connection &connection,const c::Factorial &expression) {
    const auto *definition=expression.binding_matches_input()?dynamic_cast<const FactorialDefinition *>(expression.function().get()):nullptr;
    if (!definition) throw std::invalid_argument("Factorial requires a valid native definition provider");
    return definition->restore(connection);
}
std::shared_ptr<const c::Bin> bind_native_bin(d::Connection &connection,const std::shared_ptr<const c::Bin> &expression) {
    return bind_encoding(connection,expression,c::BinHexKind::Bin);
}
d::unique_ptr<d::Expression> restore_native_bin(d::Connection &connection,const c::Bin &expression) {
    return restore_encoding(connection,expression,c::BinHexKind::Bin);
}
std::shared_ptr<const c::Hex> bind_native_hex(d::Connection &connection,const std::shared_ptr<const c::Hex> &expression) {
    return bind_encoding(connection,expression,c::BinHexKind::Hex);
}
d::unique_ptr<d::Expression> restore_native_hex(d::Connection &connection,const c::Hex &expression) {
    return restore_encoding(connection,expression,c::BinHexKind::Hex);
}
std::shared_ptr<const c::RoundBase> bind_native_round(d::Connection &connection,const std::shared_ptr<const c::RoundBase> &expression) {
    if (!expression || !expression->children_resolved()) throw std::invalid_argument("RoundBase requires resolved children");
    const auto types=c::ExpectsInputTypes::check_input_data_types(expression->children(),expression->input_types());
    if (types.is_failure()) throw std::invalid_argument(types.message);
    if (!expression->scale()->foldable()) throw std::invalid_argument("NON_FOLDABLE_INPUT: scale");
    CatalystExpressionCompiler compiler(connection,c::AttributeSeq({}));auto scale=compiler.compile(expression->scale());
    auto scale_snapshot=snapshot_native_expression(connection,*scale);
    auto scale_value=evaluate_native_constant(connection,*scale);
    if (scale_value.type()!=d::LogicalType::INTEGER) throw std::invalid_argument("native round scale must be INTEGER");
    std::vector<c::AnnotatedType> arguments{{expression->child()->data_type(),expression->child()->type_annotations()},{expression->scale()->data_type(),expression->scale()->type_annotations()}};
    auto native=bind_round_template(connection,expression->kind(),arguments[0],scale_value);
    return expression->with_native_definition(std::make_shared<RoundDefinition>(expression->kind(),expression->ansi_enabled(),arguments,expression->scale(),std::move(scale_value),std::move(scale_snapshot),snapshot_native_expression(connection,*native)));
}
d::unique_ptr<d::Expression> restore_native_round(d::Connection &connection,const c::RoundBase &expression) {
    const auto *definition=expression.binding_matches_input()?dynamic_cast<const RoundDefinition *>(expression.function().get()):nullptr;
    if (!definition) throw std::invalid_argument("RoundBase requires a valid native definition provider");
    return definition->restore(connection);
}
} // namespace cspark
