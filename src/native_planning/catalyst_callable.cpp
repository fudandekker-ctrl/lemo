#include "cspark/native_planning/catalyst_callable.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
namespace cspark {
namespace {
class NativeExpressionFunction final : public catalyst::NativeScalarFunction {
public:
    NativeExpressionFunction(std::string name, std::vector<catalyst::AnnotatedType> arguments, NativeExpressionSnapshot snapshot)
        : identity_(catalyst::ExprId::new_expr_id()), name_(std::move(name)), arguments_(std::move(arguments)),
          result_(snapshot.properties.type), snapshot_(std::move(snapshot)) {}
    std::vector<catalyst::AnnotatedType> input_types() const override { return arguments_; }
    const catalyst::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { return name_; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw; }
    bool equals(const catalyst::NativeScalarFunction &other) const override {
        const auto *native = dynamic_cast<const NativeExpressionFunction *>(&other);
        return native && identity_ == native->identity_ && name_ == native->name_ && arguments_ == native->arguments_ && result_ == native->result_ &&
            snapshot_.version == native->snapshot_.version && snapshot_.dialect_compatibility_mode == native->snapshot_.dialect_compatibility_mode &&
            snapshot_.build == native->snapshot_.build && snapshot_.payload == native->snapshot_.payload;
    }
    size_t hash_code() const override { return identity_.hash_code() ^ std::hash<std::string>{}(snapshot_.payload); }
    const NativeExpressionSnapshot &snapshot() const { return snapshot_; }
private:
    const catalyst::ExprId identity_;
    const std::string name_;
    const std::vector<catalyst::AnnotatedType> arguments_;
    const catalyst::AnnotatedType result_;
    const NativeExpressionSnapshot snapshot_;
};
class NativeExpressionCallable final : public catalyst::NativeScalarCallable {
public:
    NativeExpressionCallable(std::string name, catalyst::AnnotatedType argument, NativeExpressionSnapshot snapshot, bool grouping = false)
        : identity_(catalyst::ExprId::new_expr_id()), name_(std::move(name)), argument_(std::move(argument)),
          result_(snapshot.properties.type), snapshot_(std::move(snapshot)), grouping_(grouping) {}
    catalyst::ExprId identity() const override { return identity_; }
    const catalyst::AnnotatedType &argument_type() const override { return argument_; }
    const catalyst::AnnotatedType &result_type() const override { return result_; }
    const std::string &debug_name() const override { return name_; }
    bool deterministic() const override { return snapshot_.properties.consistent && !snapshot_.properties.volatile_expression; }
    bool throwable() const override { return snapshot_.properties.can_throw; }
    bool equals(const catalyst::NativeScalarCallable &other) const override {
        const auto *native = dynamic_cast<const NativeExpressionCallable *>(&other);
        return native && identity_ == native->identity_ && argument_ == native->argument_ && result_ == native->result_ &&
            grouping_ == native->grouping_ && snapshot_.version == native->snapshot_.version && snapshot_.dialect_compatibility_mode == native->snapshot_.dialect_compatibility_mode && snapshot_.build == native->snapshot_.build && snapshot_.payload == native->snapshot_.payload;
    }
    size_t hash_code() const override { return identity_.hash_code() ^ std::hash<std::string>{}(snapshot_.payload); }
    const NativeExpressionSnapshot &snapshot() const { return snapshot_; }
    bool grouping() const { return grouping_; }
private:
    const catalyst::ExprId identity_;
    const std::string name_;
    const catalyst::AnnotatedType argument_, result_;
    const NativeExpressionSnapshot snapshot_;
    const bool grouping_;
};
}
catalyst::NativeCallablePtr bind_native_callable(duckdb::Connection &connection, const std::string &schema,
    const std::string &name, catalyst::AnnotatedType argument) {
    if (!argument.native_type.IsComplete()) throw std::invalid_argument("native callable argument type is incomplete");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> inputs;
    inputs.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(argument.native_type, 0));
    auto expression = bind_native_scalar(connection, schema, name, std::move(inputs));
    auto snapshot = snapshot_native_expression(connection, *expression);
    return std::make_shared<NativeExpressionCallable>(schema + "." + name, std::move(argument), std::move(snapshot));
}
std::shared_ptr<const catalyst::NativeScalarFunction> bind_native_scalar_function(duckdb::Connection &connection,
    const std::string &schema, const std::string &name, std::vector<catalyst::AnnotatedType> arguments) {
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> inputs;
    for (size_t i = 0; i < arguments.size(); ++i) {
        if (!arguments[i].native_type.IsComplete()) throw std::invalid_argument("native scalar argument type is incomplete");
        if (arguments[i].annotations) throw std::invalid_argument("native scalar logical type annotations require a qualified provider");
        inputs.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(arguments[i].native_type, i));
    }
    auto expression = bind_native_scalar(connection, schema, name, std::move(inputs));
    auto snapshot = snapshot_native_expression(connection, *expression);
    return std::make_shared<NativeExpressionFunction>(schema + "." + name, std::move(arguments), std::move(snapshot));
}
std::optional<catalyst::NativeCallablePtr> bind_native_grouping_callable(duckdb::Connection &connection, catalyst::AnnotatedType argument) {
    auto prepared = prepare_native_grouping_key(connection,
        duckdb::make_uniq<duckdb::BoundReferenceExpression>(argument.native_type,0));
    if (!prepared.requires_representative) return {};
    auto snapshot = snapshot_native_expression(connection,*prepared.key);
    return std::make_shared<NativeExpressionCallable>("native_grouping_key",std::move(argument),std::move(snapshot),true);
}
bool is_native_grouping_callable(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionCallable *>(&function);
    return native && native->grouping();
}
duckdb::unique_ptr<duckdb::Expression> restore_native_scalar_function(duckdb::Connection &connection,
    const catalyst::NativeScalarFunction &function) {
    if (const auto *scalar = dynamic_cast<const NativeExpressionFunction *>(&function))
        return restore_native_expression(connection, scalar->snapshot());
    const auto *native = dynamic_cast<const NativeExpressionCallable *>(&function);
    if (!native) throw std::invalid_argument("unported native scalar function definition provider");
    if (native->grouping()) {
        auto current = prepare_native_grouping_key(connection,
            duckdb::make_uniq<duckdb::BoundReferenceExpression>(native->argument_type().native_type,0));
        if (!current.requires_representative)
            throw std::invalid_argument("Native grouping binding environment changed; rebind the planned key");
        const auto snapshot = snapshot_native_expression(connection,*current.key);
        if (snapshot.payload != native->snapshot().payload || snapshot.build != native->snapshot().build ||
            snapshot.dialect_compatibility_mode != native->snapshot().dialect_compatibility_mode)
            throw std::invalid_argument("Native grouping binding environment changed; rebind the planned key");
    }
    return restore_native_expression(connection,native->snapshot());
}
duckdb::unique_ptr<duckdb::Expression> restore_native_callable(duckdb::Connection &connection, const catalyst::NativeScalarCallable &callable) {
    const auto *native = dynamic_cast<const NativeExpressionCallable *>(&callable);
    if (!native) throw std::invalid_argument("unported native callable definition provider");
    return restore_native_scalar_function(connection,callable);
}
} // namespace cspark
