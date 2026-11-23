#include <duckdb/function/aggregate/distributive_functions.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/function/aggregate/distributive_function_utils.hpp>
#include "cspark/native_planning/catalyst_aggregate.hpp"
#include "cspark/native_planning/catalyst_callable.hpp"
#include "cspark/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
namespace cspark {
namespace {
namespace d = duckdb; namespace c = catalyst;
bool same_facts(const NativeAggregateProperties &a, const NativeAggregateProperties &b) {
    if (!a.expression.type.EqualsIncludingCollation(b.expression.type) || a.argument_types.size() != b.argument_types.size() ||
        a.expression.consistent != b.expression.consistent || a.expression.volatile_expression != b.expression.volatile_expression ||
        a.expression.can_throw != b.expression.can_throw || a.stability != b.stability || a.declared_errors != b.declared_errors ||
        a.order_dependency != b.order_dependency || a.distinct_dependency != b.distinct_dependency || a.has_combine != b.has_combine ||
        a.distinct != b.distinct || a.has_filter != b.has_filter || a.has_order_by != b.has_order_by) return false;
    for (size_t index = 0; index < a.argument_types.size(); ++index)
        if (!a.argument_types[index].EqualsIncludingCollation(b.argument_types[index])) return false;
    return true;
}
d::unique_ptr<d::BoundAggregateExpression> bind_template(d::Connection &connection, const std::string &name, const std::vector<c::AnnotatedType> &types) {
    d::vector<d::unique_ptr<d::Expression>> arguments;
    for (size_t index = 0; index < types.size(); ++index)
        arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(types[index].native_type, index));
    return bind_native_aggregate(connection, "main", name, std::move(arguments));
}
void require_count_kernel(const d::BoundAggregateExpression &expression, NativeCountRole role) {
    if (role == NativeCountRole::None) return;
    const auto expected = role == NativeCountRole::Star ? d::CountStarFun::GetFunction() : d::CountFunctionBase::GetFunction();
    if (!(expression.Function().GetCallbacks() == expected.GetCallbacks()) ||
        !(expression.Function().GetProperties() == expected.GetProperties()))
        throw std::invalid_argument("Native Count binding does not match the fixed builtin implementation");
}
class Definition final : public c::NativeAggregateDefinition {
public:
    Definition(std::string name, std::vector<c::AnnotatedType> arguments, c::AnnotatedType result, bool nullable,
        std::shared_ptr<const c::Literal> default_result, NativeAggregateProperties facts,
        NativeExpressionSnapshot function, NativeExpressionSnapshot state, NativeCountRole count_role)
        : name_(std::move(name)), arguments_(std::move(arguments)), result_(std::move(result)), nullable_(nullable),
          default_(std::move(default_result)), facts_(std::move(facts)), function_(std::move(function)), state_(std::move(state)), count_role_(count_role) {}
    const std::vector<c::AnnotatedType> &argument_types() const override { return arguments_; }
    const c::AnnotatedType &result_type() const override { return result_; }
    const d::LogicalType &state_type() const override { return state_.properties.type; }
    const std::string &name() const override { return name_; }
    bool nullable() const override { return nullable_; }
    std::shared_ptr<const c::Literal> default_result() const override { return default_; }
    bool deterministic() const override { return facts_.expression.consistent && !facts_.expression.volatile_expression; }
    bool throwable() const override { return facts_.expression.can_throw; }
    bool order_dependent() const override { return facts_.order_dependency == d::AggregateOrderDependent::ORDER_DEPENDENT; }
    bool duplicate_agnostic() const override { return facts_.distinct_dependency == d::AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT; }
    bool sort_order_irrelevant() const override {
        // CountRole is only issued after fixed builtin callbacks and properties
        // match. Do not infer the Spark family qualification from a display name
        // or apply generic NOT_ORDER_DEPENDENT metadata to arbitrary aggregates.
        return count_role_ != NativeCountRole::None &&
            facts_.order_dependency == d::AggregateOrderDependent::NOT_ORDER_DEPENDENT;
    }
    NativeCountRole count_role() const { return count_role_; }
    std::vector<c::TreePattern> node_patterns() const override {
        return count_role_ == NativeCountRole::Arguments ? std::vector<c::TreePattern>{c::TreePattern::COUNT} : std::vector<c::TreePattern>{};
    }
    bool equals(const c::NativeAggregateDefinition &other) const override {
        const auto *native = dynamic_cast<const Definition *>(&other);
        return native && count_role_ == native->count_role_ && arguments_ == native->arguments_ && result_ == native->result_ && nullable_ == native->nullable_ &&
            bool(default_) == bool(native->default_) && (!default_ || default_->fast_equals(*native->default_)) && same_facts(facts_, native->facts_) &&
            name_ == native->name_ && function_.build == native->function_.build && function_.version == native->function_.version &&
            function_.dialect_compatibility_mode == native->function_.dialect_compatibility_mode && function_.payload == native->function_.payload &&
            state_.payload == native->state_.payload;
    }
    size_t hash_code() const override { return std::hash<std::string>{}(function_.payload) ^ std::hash<std::string>{}(state_.payload) ^ std::hash<int>{}(static_cast<int>(count_role_)); }
    d::unique_ptr<d::BoundAggregateExpression> restore(d::Connection &connection, bool state) const {
        auto rebound = bind_template(connection, name_, arguments_);
        require_count_kernel(*rebound, count_role_);
        const auto rebound_facts = native_aggregate_properties(*rebound);
        const auto current = snapshot_native_expression(connection, *rebound);
        if (!same_facts(facts_, rebound_facts) || current.payload != function_.payload ||
            current.build != function_.build || current.dialect_compatibility_mode != function_.dialect_compatibility_mode)
            throw std::invalid_argument("Native aggregate binding environment changed; rebind the planned aggregate");
        auto expression = restore_native_expression(connection, state ? state_ : function_);
        if (expression->GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE)
            throw std::invalid_argument("Restored native aggregate definition is not an aggregate root");
        return d::unique_ptr_cast<d::Expression, d::BoundAggregateExpression>(std::move(expression));
    }
private:
    const std::string name_;
    const std::vector<c::AnnotatedType> arguments_;
    const c::AnnotatedType result_;
    const bool nullable_;
    const std::shared_ptr<const c::Literal> default_;
    const NativeAggregateProperties facts_;
    const NativeExpressionSnapshot function_, state_;
    const NativeCountRole count_role_;
};
enum class ResultPolicy { PreserveArgument, PreserveFirstOfTwo, Count, BoundType };
std::shared_ptr<const c::NativeAggregateFunction> bind_function(d::Connection &connection, c::Expression::Children children,
    const std::string &name, ResultPolicy policy) {
    std::vector<c::AnnotatedType> arguments;
    std::vector<d::LogicalType> input_types;
    for (const auto &child : children) {
        if (!child || !child->resolved()) throw std::invalid_argument("Native aggregate binding requires resolved arguments");
        arguments.emplace_back(child->data_type(), child->type_annotations()); input_types.push_back(child->data_type());
    }
    auto expression = bind_template(connection, name, arguments);
    const auto facts = native_aggregate_properties(*expression);
    NativeCountRole count_role = NativeCountRole::None;
    if (policy == ResultPolicy::Count) {
        if (children.size() > 1) throw std::invalid_argument("Native Count adapter requires unary Count or nullary CountStar");
        count_role = children.empty() ? NativeCountRole::Star : NativeCountRole::Arguments;
        require_count_kernel(*expression, count_role);
    }
    c::TypeAnnotationsPtr annotations;
    if (policy == ResultPolicy::PreserveArgument || policy == ResultPolicy::PreserveFirstOfTwo) {
        const size_t expected = policy == ResultPolicy::PreserveArgument ? 1 : 2;
        if (arguments.size() != expected || !facts.expression.type.EqualsIncludingCollation(arguments[0].native_type))
            throw std::invalid_argument("Native value-preserving aggregate binding changed result type");
        annotations = arguments[0].annotations;
    }
    const c::AnnotatedType result_type(facts.expression.type, annotations);
    std::shared_ptr<const c::Literal> default_result;
    if (policy == ResultPolicy::Count) {
        auto value = evaluate_native_empty_aggregate(connection, *expression, input_types);
        if (value.IsNull()) throw std::invalid_argument("Native Count empty-input result unexpectedly NULL");
        default_result = std::make_shared<c::Literal>(std::move(value), annotations);
    }
    auto snapshot = snapshot_native_expression(connection, *expression);
    auto state = export_native_aggregate_state(connection, std::move(expression));
    auto state_snapshot = snapshot_native_expression(connection, *state);
    auto definition = std::make_shared<Definition>(name, std::move(arguments), result_type, policy != ResultPolicy::Count,
        std::move(default_result), facts, std::move(snapshot), std::move(state_snapshot), count_role);
    return std::make_shared<c::NativeAggregateFunction>(std::move(children), std::move(definition));
}
}
NativeCountRole native_count_role(const catalyst::AggregateFunction &function) {
    const auto *native = dynamic_cast<const catalyst::NativeAggregateFunction *>(&function);
    if (!native || !native->binding_matches_input()) return NativeCountRole::None;
    const auto *definition = dynamic_cast<const Definition *>(native->definition().get());
    if (!definition) return NativeCountRole::None;
    const auto role = definition->count_role();
    if (role == NativeCountRole::Arguments && native->children().size() == 1) return role;
    if (role == NativeCountRole::Star && native->children().empty()) return role;
    return NativeCountRole::None;
}
std::optional<bool> native_first_ignore_nulls(duckdb::Connection &connection, const catalyst::AggregateFunction &function) {
    const auto *native = dynamic_cast<const catalyst::NativeAggregateFunction *>(&function);
    if (!native || !native->binding_matches_input() || native->children().size()!=1) return {};
    const auto *definition = dynamic_cast<const Definition *>(native->definition().get());
    if (!definition || (definition->name()!="first" && definition->name()!="any_value")) return {};
    const bool ignore = definition->name()=="any_value";
    auto actual = definition->restore(connection,false);
    bool qualified = false;
    connection.context->RunFunctionInTransaction([&] {
        auto functions = ignore ? duckdb::AnyValueFun::GetFunctions() : duckdb::FirstFun::GetFunctions();
        const auto type = native->children()[0]->data_type();
        auto builtin = functions.GetFunctionByArguments(*connection.context,{type});
        duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> children;
        children.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type,0));
        auto expected = duckdb::FunctionBinder(*connection.context).BindAggregateFunction(builtin,std::move(children));
        qualified = actual->Function().GetCallbacks()==expected->Function().GetCallbacks() &&
            actual->Function().GetProperties()==expected->Function().GetProperties() &&
            actual->GetReturnType().EqualsIncludingCollation(expected->GetReturnType()) &&
            !actual->IsDistinct() && !actual->GetFilter() && !actual->GetOrderBys() &&
            actual->GetChildren().size()==expected->GetChildren().size() &&
            bool(actual->BindInfo())==bool(expected->BindInfo());
        for (size_t index=0;qualified && index<actual->GetChildren().size();++index)
            qualified = actual->GetChildren()[index]->Equals(*expected->GetChildren()[index]);
        if (qualified && actual->BindInfo()) qualified = actual->BindInfo()->Equals(*expected->BindInfo());
    });
    return qualified ? std::optional<bool>(ignore) : std::nullopt;
}
std::shared_ptr<const catalyst::NativeAggregateFunction> bind_native_min_by(duckdb::Connection &connection,
    catalyst::Expression::Ptr value, catalyst::Expression::Ptr ordering) {
    return bind_function(connection,{std::move(value),std::move(ordering)},"arg_min_null",ResultPolicy::PreserveFirstOfTwo);
}
std::shared_ptr<const catalyst::NativeAggregateFunction> bind_native_max(duckdb::Connection &connection, catalyst::Expression::Ptr child) {
    return bind_function(connection, {std::move(child)}, "max", ResultPolicy::PreserveArgument);
}
std::shared_ptr<const catalyst::NativeAggregateFunction> bind_native_first(duckdb::Connection &connection, catalyst::Expression::Ptr child, bool ignore_nulls) {
    return bind_function(connection, {std::move(child)}, ignore_nulls ? "any_value" : "first", ResultPolicy::PreserveArgument);
}
std::shared_ptr<const catalyst::NativeAggregateFunction> bind_native_count(duckdb::Connection &connection, catalyst::Expression::Ptr child) {
    return bind_function(connection, {std::move(child)}, "count", ResultPolicy::Count);
}
std::shared_ptr<const catalyst::NativeAggregateFunction> bind_native_count_star(duckdb::Connection &connection) {
    return bind_function(connection, {}, "count_star", ResultPolicy::Count);
}
std::shared_ptr<const catalyst::NativeAggregateFunction> bind_native_sum(duckdb::Connection &connection, catalyst::Expression::Ptr child) {
    return bind_function(connection, {std::move(child)}, "sum", ResultPolicy::BoundType);
}
std::shared_ptr<const catalyst::Aggregate> prepare_native_aggregate_grouping(duckdb::Connection &connection,
    const std::shared_ptr<const catalyst::Aggregate> &aggregate) {
    namespace c = catalyst;
    if (!aggregate || !aggregate->resolved()) throw std::invalid_argument("Native grouping preparation requires a resolved Aggregate");
    struct Replacement { c::Expression::Ptr original, key, representative; };
    std::vector<Replacement> replacements;
    c::Expression::Children groups;
    for (const auto &group : aggregate->grouping_expressions()) {
        if (!group->deterministic()) throw std::invalid_argument("Native grouping preparation requires PullOutNondeterministic first");
        if (auto apply = std::dynamic_pointer_cast<const c::ApplyFunctionExpression>(group)) {
            if (is_native_grouping_callable(*apply->function())) { groups.push_back(group); continue; }
        }
        const auto found = std::find_if(replacements.begin(),replacements.end(),[&](const auto &item){
            return item.original->semantic_equals(*group);
        });
        if (found != replacements.end()) { groups.push_back(found->key); continue; }
        const auto callable = bind_native_grouping_callable(connection,c::AnnotatedType(group->data_type(),group->type_annotations()));
        if (!callable) { groups.push_back(group); continue; }
        auto key = std::make_shared<c::ApplyFunctionExpression>(*callable,c::Expression::Children{group});
        auto representative = bind_native_first(connection,group,false)->to_aggregate_expression();
        replacements.push_back({group,key,representative}); groups.push_back(key);
    }
    if (replacements.empty()) return aggregate;
    std::function<c::Expression::Ptr(const c::Expression::Ptr &)> rewrite;
    rewrite = [&](const c::Expression::Ptr &node) -> c::Expression::Ptr {
        // Native BaseSelectBinder::TryBindGroup does not bind group references
        // while inside an existing aggregate (including its FILTER arguments).
        if (std::dynamic_pointer_cast<const c::AggregateExpression>(node)) return node;
        for (const auto &item : replacements)
            if (node->semantic_equals(*item.original)) return item.representative;
        return node->map_children([&](const auto &child){ return rewrite(child); });
    };
    c::Aggregate::AggregateList outputs;
    for (const auto &output : aggregate->aggregate_expressions()) {
        const auto expression = rewrite(output);
        auto named = std::dynamic_pointer_cast<const c::NamedExpression>(expression);
        if (!named) named = std::make_shared<c::Alias>(expression,output->name(),output->expr_id(),output->qualifier(),output->metadata());
        outputs.push_back(std::move(named));
    }
    return std::make_shared<c::Aggregate>(std::move(groups),std::move(outputs),aggregate->child(),aggregate->hint());
}
duckdb::unique_ptr<duckdb::BoundAggregateExpression> restore_native_aggregate_function(duckdb::Connection &connection,
    const catalyst::NativeAggregateFunction &function, bool state) {
    if (!function.binding_matches_input()) throw std::invalid_argument("Native aggregate arguments require rebinding");
    const auto *definition = dynamic_cast<const Definition *>(function.definition().get());
    if (!definition) throw std::invalid_argument("Unported native aggregate definition provider");
    return definition->restore(connection, state);
}
duckdb::Value evaluate_native_aggregate_empty_result(duckdb::Connection &connection,
    const catalyst::NativeAggregateFunction &function) {
    auto bound = restore_native_aggregate_function(connection, function, false);
    std::vector<duckdb::LogicalType> argument_types;
    for (const auto &argument : function.children()) argument_types.push_back(argument->data_type());
    return evaluate_native_empty_aggregate(connection, *bound, argument_types);
}
} // namespace cspark
