#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/python_udf.hpp"
#include "lemo/catalyst/expressions/named_argument_expression.hpp"
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_case_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
#include <duckdb/planner/expression/bound_lambda_expression.hpp>
#include <duckdb/planner/expression_iterator.hpp>
namespace lemo {
void qualify_native_scalar_udf(const catalyst::PythonUDF &udf) {
    const auto function = udf.scalar_function();
    if (!function) throw std::invalid_argument("scalar Eval requires its actual native function definition");
    if (!(function->result_type() == udf.result_type()) || function->deterministic() != udf.udf_deterministic())
        throw std::invalid_argument("scalar Eval native result type or determinism differs from its declared UDF");
    const auto arguments = function->input_types();
    const auto children = udf.children();
    if (arguments.size() != children.size()) throw std::invalid_argument("scalar Eval native argument arity differs");
    auto access = execution::CurrentAccess::get();
    for (size_t i = 0; i < children.size(); ++i) {
        if (access.cast<const catalyst::NamedArgumentExpression>(children[i]))
            throw std::invalid_argument("scalar Eval named arguments require a qualified native parameter mapping");
        if (!children[i]->resolved() || !(arguments[i] == catalyst::AnnotatedType(children[i]->data_type(), children[i]->type_annotations())))
            throw std::invalid_argument("scalar Eval native argument type requires rebinding");
    }
}
namespace {
class NativeExpressionFunction final : public catalyst::NativeScalarFunction {
    using Fields = catalyst::PlanningFields<catalyst::ExprId, std::string, catalyst::QualifiedNative<std::vector<catalyst::AnnotatedType>>, catalyst::QualifiedNative<catalyst::AnnotatedType>, catalyst::QualifiedNative<NativeExpressionSnapshot>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeExpressionFunction>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, std::string name, std::vector<catalyst::AnnotatedType> arguments, NativeExpressionSnapshot snapshot) {
        auto identity = catalyst::ExprId::new_expr_id();
        auto stored_arguments = catalyst::qualify_native(std::move(arguments));
        auto result = catalyst::qualify_native(catalyst::AnnotatedType(snapshot.properties.type));
        auto stored_snapshot = catalyst::qualify_native(std::move(snapshot));
        return {Fields(std::make_tuple(identity, std::move(name), std::move(stored_arguments), std::move(result), std::move(stored_snapshot)))};
    }
public:
    NativeExpressionFunction(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept : catalyst::NativeScalarFunction(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { catalyst::NativeScalarFunction::Trace(visitor); fields_.Trace(visitor); }
    std::vector<catalyst::AnnotatedType> input_types() const override { return fields_.get<2>().get(); }
    const catalyst::AnnotatedType &result_type() const override { return fields_.get<3>().get(); }
    const std::string &debug_name() const override { return fields_.get<1>(); }
    bool deterministic() const override { return fields_.get<4>().get().properties.consistent && !fields_.get<4>().get().properties.volatile_expression; }
    bool throwable() const override { return fields_.get<4>().get().properties.can_throw; }
    bool equals(const catalyst::NativeScalarFunction &other) const override {
        const auto *native = dynamic_cast<const NativeExpressionFunction *>(&other);
        return native && fields_.get<0>() == native->fields_.get<0>() && fields_.get<1>() == native->fields_.get<1>() && fields_.get<2>().get() == native->fields_.get<2>().get() && fields_.get<3>().get() == native->fields_.get<3>().get() &&
            fields_.get<4>().get().version == native->fields_.get<4>().get().version && fields_.get<4>().get().dialect_compatibility_mode == native->fields_.get<4>().get().dialect_compatibility_mode &&
            fields_.get<4>().get().build == native->fields_.get<4>().get().build && fields_.get<4>().get().payload == native->fields_.get<4>().get().payload;
    }
    size_t hash_code() const override { return fields_.get<0>().hash_code() ^ std::hash<std::string>{}(fields_.get<4>().get().payload); }
    const NativeExpressionSnapshot &snapshot() const { return fields_.get<4>().get(); }
private:
    const Fields fields_;
};
class NativeExpressionCallable final : public catalyst::NativeScalarCallable {
    using Fields = catalyst::PlanningFields<catalyst::ExprId, std::string, catalyst::QualifiedNative<catalyst::AnnotatedType>, catalyst::QualifiedNative<catalyst::AnnotatedType>, catalyst::QualifiedNative<NativeExpressionSnapshot>, bool>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<NativeExpressionCallable>;
    static GCArgs prepare(catalyst::PlanningOwnerAccess &, std::string name, catalyst::AnnotatedType argument, NativeExpressionSnapshot snapshot, bool grouping = false) {
        auto identity = catalyst::ExprId::new_expr_id();
        auto stored_argument = catalyst::qualify_native(std::move(argument));
        auto result = catalyst::qualify_native(catalyst::AnnotatedType(snapshot.properties.type));
        auto stored_snapshot = catalyst::qualify_native(std::move(snapshot));
        return {Fields(std::make_tuple(identity, std::move(name), std::move(stored_argument), std::move(result), std::move(stored_snapshot), grouping))};
    }
public:
    NativeExpressionCallable(catalyst::PlanningOwnerAccess &access, GCArgs &&args) noexcept : catalyst::NativeScalarCallable(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { catalyst::NativeScalarCallable::Trace(visitor); fields_.Trace(visitor); }
    catalyst::ExprId identity() const override { return fields_.get<0>(); }
    const catalyst::AnnotatedType &argument_type() const override { return fields_.get<2>().get(); }
    const catalyst::AnnotatedType &result_type() const override { return fields_.get<3>().get(); }
    const std::string &debug_name() const override { return fields_.get<1>(); }
    bool deterministic() const override { return fields_.get<4>().get().properties.consistent && !fields_.get<4>().get().properties.volatile_expression; }
    bool throwable() const override { return fields_.get<4>().get().properties.can_throw; }
    bool equals(const catalyst::NativeScalarCallable &other) const override {
        const auto *native = dynamic_cast<const NativeExpressionCallable *>(&other);
        return native && fields_.get<0>() == native->fields_.get<0>() && fields_.get<2>().get() == native->fields_.get<2>().get() && fields_.get<3>().get() == native->fields_.get<3>().get() &&
            fields_.get<5>() == native->fields_.get<5>() && fields_.get<4>().get().version == native->fields_.get<4>().get().version && fields_.get<4>().get().dialect_compatibility_mode == native->fields_.get<4>().get().dialect_compatibility_mode && fields_.get<4>().get().build == native->fields_.get<4>().get().build && fields_.get<4>().get().payload == native->fields_.get<4>().get().payload;
    }
    size_t hash_code() const override { return fields_.get<0>().hash_code() ^ std::hash<std::string>{}(fields_.get<4>().get().payload); }
    const NativeExpressionSnapshot &snapshot() const { return fields_.get<4>().get(); }
    bool grouping() const { return fields_.get<5>(); }
private:
    const Fields fields_;
};
}
catalyst::NativeCallablePtr bind_native_callable(duckdb::Connection &connection, const std::string &schema,
    const std::string &name, catalyst::AnnotatedType argument) {
    if (!argument.native_type.IsComplete()) throw std::invalid_argument("native callable argument type is incomplete");
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> inputs;
    inputs.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(argument.native_type, 0));
    auto expression = bind_native_scalar(connection, schema, name, std::move(inputs));
    auto snapshot = snapshot_native_expression(connection, *expression);
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<NativeExpressionCallable>::make(access, schema + "." + name, std::move(argument), std::move(snapshot));
}
catalyst::PlanningBorrow<const catalyst::NativeScalarFunction> bind_native_scalar_function(duckdb::Connection &connection,
    const std::string &schema, const std::string &name, std::vector<catalyst::AnnotatedType> arguments) {
    duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> inputs;
    for (size_t i = 0; i < arguments.size(); ++i) {
        if (!arguments[i].native_type.IsComplete()) throw std::invalid_argument("native scalar argument type is incomplete");
        if (arguments[i].annotations) throw std::invalid_argument("native scalar logical type annotations require a qualified provider");
        inputs.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(arguments[i].native_type, i));
    }
    auto expression = bind_native_scalar(connection, schema, name, std::move(inputs));
    auto snapshot = snapshot_native_expression(connection, *expression);
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<NativeExpressionFunction>::make(access, schema + "." + name, std::move(arguments), std::move(snapshot));
}
std::optional<catalyst::NativeCallablePtr> bind_native_grouping_callable(duckdb::Connection &connection, catalyst::AnnotatedType argument) {
    auto prepared = prepare_native_grouping_key(connection,
        duckdb::make_uniq<duckdb::BoundReferenceExpression>(argument.native_type,0));
    if (!prepared.requires_representative) return {};
    auto snapshot = snapshot_native_expression(connection,*prepared.key);
    auto access = execution::CurrentAccess::get();
    return catalyst::NodeFactory<NativeExpressionCallable>::make(access, "native_grouping_key",std::move(argument),std::move(snapshot),true);
}
bool is_native_grouping_callable(const catalyst::NativeScalarFunction &function) {
    const auto *native = dynamic_cast<const NativeExpressionCallable *>(&function);
    return native && native->grouping();
}
duckdb::unique_ptr<duckdb::Expression> restore_native_scalar_function(duckdb::Connection &connection,
    const catalyst::NativeScalarFunction &function) {
    if (const auto *ordered = dynamic_cast<const catalyst::OrderedFilterCallable *>(&function)) {
        // Fixed DuckDB 2.0.0 execute_case.cpp selects inner first, then executes
        // only the selected outer rows. Do not lower this to a conjunction:
        // execute_conjunction.cpp may adaptively reorder its children.
        auto inner = restore_native_callable(connection, *ordered->inner());
        auto outer = restore_native_callable(connection, *ordered->outer());
        const auto &input_type = ordered->argument_type().native_type;
        const auto qualify = [&](duckdb::Expression &expression) {
            if (expression.GetReturnType() != duckdb::LogicalType::BOOLEAN)
                throw std::invalid_argument("ordered filter native result must remain BOOLEAN");
            // ExpressionIterator respects bound-lambda scope boundaries. A
            // restored nested invoke's bind-data locals are not outer slots.
            duckdb::ExpressionIterator::VisitExpression<duckdb::BoundReferenceExpression>(expression,
                [&](const duckdb::BoundReferenceExpression &reference) {
                    if (reference.Index() != 0 || !reference.GetReturnType().EqualsIncludingCollation(input_type))
                        throw std::invalid_argument("ordered filter native input slot/type mismatch");
                });
        };
        qualify(*inner); qualify(*outer);
        const auto boolean = [](bool value) {
            return duckdb::make_uniq<duckdb::BoundConstantExpression>(duckdb::Value::BOOLEAN(value));
        };
        // Spark's combined function returns primitive Boolean. Native NULL
        // predicates have the same rejection result as a standalone filter;
        // normalize both leaves to non-NULL Boolean, without evaluating twice.
        auto outer_boolean = duckdb::make_uniq<duckdb::BoundCaseExpression>(
            std::move(outer), boolean(true), boolean(false));
        auto body = duckdb::make_uniq<duckdb::BoundCaseExpression>(
            std::move(inner), std::move(outer_boolean), boolean(false));
        // Bind data owns the body. The caller's actual input expression is
        // substituted only at invoke's single argument, so volatile or throwing
        // deserializers run once, not once for each occurrence in the body.
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> arguments;
        arguments.push_back(duckdb::make_uniq<duckdb::BoundLambdaExpression>(
            duckdb::ExpressionType::LAMBDA, duckdb::LogicalType::LAMBDA, std::move(body), 1));
        arguments.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(input_type, 0));
        // Native invoke propagates the body's volatility/fallibility and owns
        // evaluation, vector selection, lambda state and definition serde.
        return bind_native_scalar(connection, "main", "invoke", std::move(arguments));
    }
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
    return restore_native_scalar_function(connection,callable);
}
} // namespace lemo
