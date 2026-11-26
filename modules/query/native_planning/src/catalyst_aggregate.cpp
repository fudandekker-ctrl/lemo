#include <duckdb/main/connection.hpp>
#include <duckdb/function/aggregate/distributive_functions.hpp>
#include <core_functions/aggregate/distributive_functions.hpp>
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include <duckdb/function/function_binder.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/function/aggregate/distributive_function_utils.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <type_traits>
#include <algorithm>
#include <limits>
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
namespace lemo {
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
    if (name == "count" && arguments.size() > 1) {
        // Spark Count.scala counts a row only when every argument is present.
        // Keep the argument tuple for DISTINCT extraction. Match the existing
        // native v16 count-compatibility adapter: COUNTSTAR with an all-present
        // FILTER, so an external FILTER retains native short-circuit/error scope.
        d::unique_ptr<d::Expression> present;
        for (auto &argument : arguments) {
            auto test = d::make_uniq<d::BoundOperatorExpression>(d::ExpressionType::OPERATOR_IS_NOT_NULL,d::LogicalType::BOOLEAN);
            test->GetChildrenMutable().push_back(std::move(argument));
            if (present) present = d::make_uniq<d::BoundConjunctionExpression>(
                d::ExpressionType::CONJUNCTION_AND,std::move(present),std::move(test));
            else present = std::move(test);
        }
        arguments.clear();
        return bind_native_aggregate(connection,"main","count_star",std::move(arguments),std::move(present));
    }
    return bind_native_aggregate(connection, "main", name, std::move(arguments));
}
void require_count_kernel(const d::BoundAggregateExpression &expression, NativeCountRole role) {
    if (role == NativeCountRole::None) return;
    const auto expected = role == NativeCountRole::Star ? d::CountStarFun::GetFunction() : d::CountFunctionBase::GetFunction();
    if (!(expression.Function().GetCallbacks() == expected.GetCallbacks()) ||
        !(expression.Function().GetProperties() == expected.GetProperties()))
        throw std::invalid_argument("Native Count binding does not match the fixed builtin implementation");
}
// Bind the pinned intrinsic rather than accepting a same-name catalog UDAF.
// A reduced decimal sum keeps the original physical input width, including
// SMALLINT's int64 accumulator and INTEGER's hugeint accumulator.
d::unique_ptr<d::BoundAggregateExpression> bind_sum_template(d::Connection &connection,
        const std::vector<c::AnnotatedType> &types, const std::optional<d::LogicalType> &raw_type = {}) {
    if (types.size() != 1) throw std::invalid_argument("native Sum requires one input");
    d::vector<d::unique_ptr<d::Expression>> inputs;
    d::unique_ptr<d::Expression> input = d::make_uniq<d::BoundReferenceExpression>(types[0].native_type, 0);
    if (raw_type) {
        if (types[0].native_type != d::LogicalType::BIGINT ||
            (*raw_type != d::LogicalType::SMALLINT && *raw_type != d::LogicalType::INTEGER))
            throw std::invalid_argument("invalid raw decimal Sum input layout");
        input = d::BoundCastExpression::AddDefaultCastToType(std::move(input), *raw_type);
    }
    const auto physical = input->GetReturnType();
    inputs.push_back(std::move(input));
    d::unique_ptr<d::BoundAggregateExpression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto functions = d::SumFun::GetFunctions();
        auto builtin = *functions.GetFunctionByArguments(*connection.context, {physical});
        builtin.SetName("sum");
        result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(inputs));
    });
    return result;
}
bool same_sum_kernel(const d::BoundAggregateExpression &actual, const d::BoundAggregateExpression &expected) {
    if (!(actual.Function().GetCallbacks() == expected.Function().GetCallbacks()) ||
        !(actual.Function().GetProperties() == expected.Function().GetProperties()) ||
        !actual.GetReturnType().EqualsIncludingCollation(expected.GetReturnType()) ||
        actual.IsDistinct() || actual.GetFilter() || actual.GetOrderBys() ||
        actual.GetChildren().size() != expected.GetChildren().size() ||
        bool(actual.BindInfo()) != bool(expected.BindInfo())) return false;
    for (size_t i = 0; i < actual.GetChildren().size(); ++i)
        if (!actual.GetChildren()[i]->Equals(*expected.GetChildren()[i])) return false;
    return !actual.BindInfo() || actual.BindInfo()->Equals(*expected.BindInfo());
}
class Definition final : public c::NativeAggregateDefinition {
    using Fields = c::PlanningFields<std::string, c::QualifiedNative<std::vector<c::AnnotatedType>>, c::QualifiedNative<c::AnnotatedType>, bool, cppgc::Member<const c::Literal>, c::QualifiedNative<NativeAggregateProperties>, c::QualifiedNative<NativeExpressionSnapshot>, c::QualifiedNative<NativeExpressionSnapshot>, NativeCountRole, bool, std::optional<c::QualifiedNative<d::LogicalType>>>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, std::string name, std::vector<c::AnnotatedType> arguments,
            c::AnnotatedType result, bool nullable, c::PlanningBorrow<const c::Literal> default_result,
            NativeAggregateProperties facts, NativeExpressionSnapshot function, NativeExpressionSnapshot state, NativeCountRole count_role,
            bool builtin_sum = false, std::optional<d::LogicalType> raw_sum_type = {}) {
        auto stored_arguments = c::qualify_native(std::move(arguments));
        auto stored_result = c::qualify_native(std::move(result));
        auto stored_default = access.member(default_result);
        auto stored_facts = c::qualify_native(std::move(facts));
        auto stored_function = c::qualify_native(std::move(function));
        auto stored_state = c::qualify_native(std::move(state));
        std::optional<c::QualifiedNative<d::LogicalType>> stored_raw;
        if (raw_sum_type) stored_raw.emplace(c::qualify_native(*raw_sum_type));
        return {Fields(std::make_tuple(std::move(name), std::move(stored_arguments), std::move(stored_result), nullable,
            stored_default, std::move(stored_facts), std::move(stored_function), std::move(stored_state), count_role, builtin_sum, std::move(stored_raw)))};
    }
public:
    Definition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeAggregateDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { c::NativeAggregateDefinition::Trace(visitor); fields_.Trace(visitor); }
    const std::vector<c::AnnotatedType> &argument_types() const override { return fields_.get<1>().get(); }
    const c::AnnotatedType &result_type() const override { return fields_.get<2>().get(); }
    const d::LogicalType &state_type() const override { return fields_.get<7>().get().properties.type; }
    const std::string &name() const override { return fields_.get<0>(); }
    bool nullable() const override { return fields_.get<3>(); }
    c::PlanningBorrow<const c::Literal> default_result() const override { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<4>()); }
    bool deterministic() const override { return fields_.get<5>().get().expression.consistent && !fields_.get<5>().get().expression.volatile_expression; }
    bool throwable() const override { return fields_.get<5>().get().expression.can_throw; }
    bool order_dependent() const override { return fields_.get<5>().get().order_dependency == d::AggregateOrderDependent::ORDER_DEPENDENT; }
    bool duplicate_agnostic() const override { return fields_.get<5>().get().distinct_dependency == d::AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT; }
    bool sort_order_irrelevant() const override {
        // CountRole is only issued after fixed builtin callbacks and properties
        // match. Do not infer the Spark family qualification from a display name
        // or apply generic NOT_ORDER_DEPENDENT metadata to arbitrary aggregates.
        return fields_.get<8>() != NativeCountRole::None &&
            fields_.get<5>().get().order_dependency == d::AggregateOrderDependent::NOT_ORDER_DEPENDENT;
    }
    NativeCountRole count_role() const { return fields_.get<8>(); }
    bool builtin_sum() const { return fields_.get<9>(); }
    std::optional<d::LogicalType> raw_sum_type() const {
        return fields_.get<10>() ? std::optional<d::LogicalType>(fields_.get<10>()->get()) : std::nullopt;
    }
    const NativeExpressionSnapshot &function_snapshot() const { return fields_.get<6>().get(); }
    const NativeExpressionSnapshot &state_snapshot() const { return fields_.get<7>().get(); }
    const NativeAggregateProperties &facts() const { return fields_.get<5>().get(); }
    std::vector<c::TreePattern> node_patterns() const override {
        if (fields_.get<8>() == NativeCountRole::Arguments ||
            (fields_.get<8>() == NativeCountRole::Star && fields_.get<0>() == "count" && fields_.get<1>().get().size() > 1))
            return {c::TreePattern::COUNT};
        return builtin_sum() ? std::vector<c::TreePattern>{c::TreePattern::SUM} : std::vector<c::TreePattern>{};
    }
    bool equals(const c::NativeAggregateDefinition &other) const override {
        const auto *native = dynamic_cast<const Definition *>(&other);
        return native && builtin_sum() == native->builtin_sum() && raw_sum_type() == native->raw_sum_type() &&
            fields_.get<8>() == native->fields_.get<8>() && fields_.get<1>().get() == native->fields_.get<1>().get() && fields_.get<2>().get() == native->fields_.get<2>().get() && fields_.get<3>() == native->fields_.get<3>() &&
            bool(default_result()) == bool(native->default_result()) && (!default_result() || default_result()->fast_equals(*native->default_result())) && same_facts(fields_.get<5>().get(), native->fields_.get<5>().get()) &&
            fields_.get<0>() == native->fields_.get<0>() && fields_.get<6>().get().build == native->fields_.get<6>().get().build && fields_.get<6>().get().version == native->fields_.get<6>().get().version &&
            fields_.get<6>().get().dialect_compatibility_mode == native->fields_.get<6>().get().dialect_compatibility_mode && fields_.get<6>().get().payload == native->fields_.get<6>().get().payload &&
            fields_.get<7>().get().payload == native->fields_.get<7>().get().payload;
    }
    size_t hash_code() const override { return std::hash<std::string>{}(fields_.get<6>().get().payload) ^ std::hash<std::string>{}(fields_.get<7>().get().payload) ^ std::hash<int>{}(static_cast<int>(fields_.get<8>())); }
    d::unique_ptr<d::BoundAggregateExpression> restore(d::Connection &connection, bool state) const {
        auto rebound = raw_sum_type() ? bind_sum_template(connection, argument_types(), raw_sum_type()) :
            bind_template(connection, fields_.get<0>(), fields_.get<1>().get());
        require_count_kernel(*rebound, fields_.get<8>());
        if (builtin_sum()) {
            const auto expected = bind_sum_template(connection, argument_types(), raw_sum_type());
            if (!same_sum_kernel(*rebound, *expected))
                throw std::invalid_argument("Native Sum binding no longer matches the fixed intrinsic");
        }
        const auto rebound_facts = native_aggregate_properties(*rebound);
        const auto current = snapshot_native_expression(connection, *rebound);
        if (!same_facts(fields_.get<5>().get(), rebound_facts) || current.payload != fields_.get<6>().get().payload ||
            current.build != fields_.get<6>().get().build || current.dialect_compatibility_mode != fields_.get<6>().get().dialect_compatibility_mode)
            throw std::invalid_argument("Native aggregate binding environment changed; rebind the planned aggregate");
        if (raw_sum_type()) {
            // Recreate from the same pinned intrinsic, including the physical
            // input cast, instead of resolving a catalog overload on restore.
            d::unique_ptr<d::BoundAggregateExpression> expression;
            if (state) expression = export_native_aggregate_state(connection, std::move(rebound));
            else expression = std::move(rebound);
            const auto current_snapshot = snapshot_native_expression(connection, *expression);
            const auto &expected_snapshot = state ? fields_.get<7>().get() : fields_.get<6>().get();
            if (current_snapshot.payload != expected_snapshot.payload || current_snapshot.build != expected_snapshot.build ||
                current_snapshot.dialect_compatibility_mode != expected_snapshot.dialect_compatibility_mode)
                throw std::invalid_argument("Native raw Sum state definition changed; rebind");
            return expression;
        }
        auto expression = restore_native_expression(connection, state ? fields_.get<7>().get() : fields_.get<6>().get());
        if (expression->GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE)
            throw std::invalid_argument("Restored native aggregate definition is not an aggregate root");
        return d::unique_ptr_cast<d::Expression, d::BoundAggregateExpression>(std::move(expression));
    }
private:
    const Fields fields_;
};
// Exact compiler metadata identity. Length-prefixes and hex preserve binary
// snapshots/values; this is never a row codec or a Task protocol representation.
void identity_field(std::string &out,const std::string &value) {
    out+=std::to_string(value.size());out+=':';out+=value;
}
std::string identity_hex(const std::string &bytes) {
    static constexpr char digits[]="0123456789abcdef";
    std::string out;out.reserve(bytes.size()*2);
    for(unsigned char byte:bytes) {out+=digits[byte>>4];out+=digits[byte&15];}
    return out;
}
template<class T> void identity_native(std::string &out,const T &value) {
    d::MemoryStream stream;d::BinarySerializer::Serialize(value,stream);
    identity_field(out,identity_hex(std::string(reinterpret_cast<const char *>(stream.GetData()),stream.GetPosition())));
}
void identity_number(std::string &out,int64_t value) { identity_field(out,std::to_string(value)); }
void identity_metadata(std::string &,const c::Metadata &);
void identity_metadata_value(std::string &out,const c::MetadataValue &entry) {
    identity_number(out,int64_t(entry.value.index()));
    std::visit([&](const auto &value) {
        using T=std::decay_t<decltype(value)>;
        if constexpr(std::is_same_v<T,std::monostate>) {}
        else if constexpr(std::is_same_v<T,c::Metadata>) identity_metadata(out,value);
        else if constexpr(std::is_same_v<T,bool>) identity_native(out,d::Value::BOOLEAN(value));
        else if constexpr(std::is_same_v<T,int64_t>) identity_native(out,d::Value::BIGINT(value));
        else if constexpr(std::is_same_v<T,double>) identity_native(out,d::Value::DOUBLE(value));
        else if constexpr(std::is_same_v<T,std::string>) identity_field(out,identity_hex(value));
        else {
            identity_number(out,int64_t(value.size()));
            for(const auto &item:value) {
                typename T::value_type copy=item;
                identity_metadata_value(out,c::MetadataValue{c::MetadataValue::Value(std::move(copy))});
            }
        }
    },entry.value);
}
void identity_metadata(std::string &out,const c::Metadata &metadata) {
    identity_number(out,int64_t(metadata.entries().size()));
    for(const auto &entry:metadata.entries()) {identity_field(out,identity_hex(entry.first));identity_metadata_value(out,entry.second);}
}
void identity_annotations(std::string &out,const c::TypeAnnotationsPtr &annotations) {
    identity_number(out,bool(annotations));if(!annotations)return;
    identity_native(out,annotations->data_type());
    identity_number(out,bool(annotations->contains_null()));
    if(annotations->contains_null())identity_number(out,*annotations->contains_null());
    identity_number(out,int64_t(annotations->fields().size()));
    for(const auto &field:annotations->fields()) {
        identity_field(out,identity_hex(field.name));identity_native(out,field.data_type);identity_number(out,field.nullable);
        identity_metadata(out,field.metadata);identity_annotations(out,field.type_annotations);
    }
    identity_number(out,int64_t(annotations->children().size()));
    for(const auto &child:annotations->children())identity_annotations(out,child);
}
void identity_properties(std::string &out,const NativeExpressionProperties &properties) {
    identity_native(out,properties.type);identity_number(out,properties.foldable);identity_number(out,properties.consistent);
    identity_number(out,properties.volatile_expression);identity_number(out,properties.can_throw);
}
void identity_snapshot(std::string &out,const NativeExpressionSnapshot &snapshot) {
    identity_number(out,snapshot.version);identity_field(out,identity_hex(snapshot.build));
    identity_number(out,snapshot.dialect_compatibility_mode);identity_properties(out,snapshot.properties);
    identity_field(out,identity_hex(snapshot.payload));
}
std::string definition_identity(const Definition &definition) {
    std::string out="native-aggregate-state-identity:1:";
    identity_snapshot(out,definition.function_snapshot());identity_snapshot(out,definition.state_snapshot());
    identity_field(out,identity_hex(definition.name()));identity_number(out,int64_t(definition.count_role()));
    identity_number(out,int64_t(definition.argument_types().size()));
    for(const auto &argument:definition.argument_types()) {identity_native(out,argument.native_type);identity_annotations(out,argument.annotations);}
    identity_native(out,definition.result_type().native_type);identity_annotations(out,definition.result_type().annotations);
    identity_number(out,definition.nullable());const auto value=definition.default_result();identity_number(out,bool(value));
    if(value) {identity_native(out,value->value());identity_annotations(out,value->type_annotations());}
    const auto &facts=definition.facts();identity_properties(out,facts.expression);
    identity_number(out,int64_t(facts.argument_types.size()));for(const auto &type:facts.argument_types)identity_native(out,type);
    identity_number(out,int64_t(facts.stability));identity_number(out,int64_t(facts.declared_errors));
    identity_number(out,int64_t(facts.order_dependency));identity_number(out,int64_t(facts.distinct_dependency));
    identity_number(out,facts.has_combine);identity_number(out,facts.distinct);identity_number(out,facts.has_filter);identity_number(out,facts.has_order_by);
    return out;
}
enum class ResultPolicy { PreserveArgument, PreserveFirstOfTwo, Count, BoundType };
c::PlanningBorrow<const c::NativeAggregateFunction> bind_function(d::Connection &connection, c::Expression::Children children,
    const std::string &name, ResultPolicy policy, bool discover_default = false) {
    auto access = execution::CurrentAccess::get();
    std::vector<c::AnnotatedType> arguments;
    std::vector<d::LogicalType> input_types;
    for (const auto &child : children) {
        if (!child || !child->resolved()) throw std::invalid_argument("Native aggregate binding requires resolved arguments");
        arguments.emplace_back(child->data_type(), child->type_annotations()); input_types.push_back(child->data_type());
    }
    auto expression = bind_template(connection, name, arguments);
    const bool decimal_sum_candidate = name == "sum" && policy == ResultPolicy::BoundType && arguments.size() == 1 &&
        arguments[0].native_type.id() == d::LogicalTypeId::DECIMAL && !arguments[0].native_type.HasAlias() && !arguments[0].annotations;
    const bool builtin_sum = decimal_sum_candidate && same_sum_kernel(*expression, *bind_sum_template(connection, arguments));
    const auto facts = native_aggregate_properties(*expression);
    NativeCountRole count_role = NativeCountRole::None;
    if (policy == ResultPolicy::Count) {
        count_role = children.size() == 1 ? NativeCountRole::Arguments : NativeCountRole::Star;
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
    c::PlanningBorrow<const c::Literal> default_result;
    if (policy == ResultPolicy::Count || discover_default) {
        auto empty_value = evaluate_native_empty_aggregate(connection,*expression,input_types);
        if (policy == ResultPolicy::Count && empty_value.IsNull())
            throw std::invalid_argument("Native Count empty-input result unexpectedly NULL");
        if (!empty_value.IsNull())
            default_result = c::NodeFactory<c::Literal>::make(access,std::move(empty_value),annotations);
    }
    auto snapshot = snapshot_native_expression(connection, *expression);
    auto state = export_native_aggregate_state(connection, std::move(expression));
    auto state_snapshot = snapshot_native_expression(connection, *state);
    auto definition = c::NodeFactory<Definition>::make(access, name, std::move(arguments), result_type, policy != ResultPolicy::Count,
        std::move(default_result), facts, std::move(snapshot), std::move(state_snapshot), count_role, builtin_sum);
    return c::NodeFactory<c::NativeAggregateFunction>::make(access, std::move(children), std::move(definition));
}
}
namespace {
bool distinct_integer(const c::Expression::Ptr &value) {
    return value && !value->type_annotations() && !value->data_type().HasAlias() &&
        (value->data_type() == d::LogicalType::INTEGER || value->data_type() == d::LogicalType::BIGINT);
}
c::PlanningBorrow<const c::AggregateExpression> count_result(c::Expression::Ptr value) {
    auto access = c::CurrentAccess::get();
    while (const auto alias = access.cast<const c::Alias>(value)) value = alias->child();
    const auto call = access.cast<const c::AggregateExpression>(value);
    if (!call || call->mode() != c::AggregateMode::Complete ||
            native_count_role(*call->aggregate_function()) != NativeCountRole::Arguments ||
            call->aggregate_function()->children().size() != 1) return {};
    const auto arg = access.cast<const c::AttributeReference>(call->aggregate_function()->children()[0]);
    return arg && distinct_integer(arg) ? call : c::PlanningBorrow<const c::AggregateExpression>{};
}
bool integer_literal(const c::Expression::Ptr &value, int32_t expected) {
    const auto literal = c::CurrentAccess::get().cast<const c::Literal>(value);
    return literal && literal->data_type() == d::LogicalType::INTEGER && !literal->value().IsNull() &&
        literal->value().GetValue<int32_t>() == expected;
}
}
namespace {
bool distinct_count_results(const c::Aggregate::AggregateList &results) {
    if (results.size() < 2) return false;
    std::vector<c::Expression::Ptr> arguments;
    for (const auto &result : results) {
        const auto call = count_result(result);
        if (!call || !call->is_distinct() || call->filter()) return false;
        const auto arg = call->aggregate_function()->children()[0];
        for (const auto &previous : arguments) if (previous->semantic_equals(*arg)) return false;
        arguments.push_back(arg);
    }
    return true;
}
}
bool native_distinct_key_attributes(const c::LogicalPlan::Attributes &keys) {
    auto access = c::CurrentAccess::get();
    return !keys.empty() && std::all_of(keys.begin(),keys.end(),[&](const auto &key) {
        return access.cast<const c::AttributeReference>(key) && distinct_integer(key);
    });
}
bool native_key_only_aggregate_input(const c::Aggregate &node) {
    auto access = c::CurrentAccess::get();
    c::LogicalPlan::Attributes groups;
    for (const auto &group : node.grouping_expressions()) {
        const auto attribute = access.cast<const c::AttributeReference>(group);
        if (!attribute) return false;
        groups.push_back(attribute);
    }
    if (!native_distinct_key_attributes(groups)) return false;
    c::AttributeSet keys;
    for (const auto &group : groups) keys = keys.added(group);
    for (const auto &result : node.aggregate_expressions())
        if (!result || !result->deterministic() || c::AggregateExpression::contains_aggregate(*result) ||
                !result->references().subset_of(keys)) return false;
    return true;
}
bool native_ordinary_count_aggregate_input(const c::Aggregate &node) {
    auto access = c::CurrentAccess::get();
    const auto groups = node.grouping_expressions();
    for (const auto &group : groups)
        if (!access.cast<const c::AttributeReference>(group) || !distinct_integer(group)) return false;
    bool has_count = false;
    for (const auto &result : node.aggregate_expressions()) {
        c::Expression::Ptr value = result;
        while (const auto alias = access.cast<const c::Alias>(value)) value = alias->child();
        if (const auto attribute = access.cast<const c::AttributeReference>(value)) {
            if (std::none_of(groups.begin(),groups.end(),[&](const auto &group) {
                    return group->fast_equals(*attribute);
                })) return false;
            continue;
        }
        const auto call = access.cast<const c::AggregateExpression>(value);
        if (!call || call->mode()!=c::AggregateMode::Complete || call->is_distinct() || call->filter() ||
                native_count_role(*call->aggregate_function())==NativeCountRole::None) return false;
        has_count = true;
    }
    return has_count;
}
bool native_multi_count_distinct_input(const c::Aggregate &node) {
    const auto groups = node.grouping_expressions().size();
    if (node.aggregate_expressions().size() < groups + 2) return false;
    for (size_t i = 0; i < groups; ++i)
        if (!c::CurrentAccess::get().cast<const c::AttributeReference>(node.grouping_expressions()[i]) ||
                !distinct_integer(node.grouping_expressions()[i]) ||
                !node.aggregate_expressions()[i]->fast_equals(*node.grouping_expressions()[i])) return false;
    const auto results = node.aggregate_expressions();
    return distinct_count_results(c::Aggregate::AggregateList(results.begin()+groups,results.end()));
}
bool native_multi_count_distinct_expansion(const c::Expand::Projections &rows,
        const c::LogicalPlan::Attributes &output, const c::LogicalPlan::Attributes &input) {
    const size_t distincts = rows.size();
    if (distincts < 2 || distincts > size_t(std::numeric_limits<int32_t>::max()) || output.size() < distincts + 1) return false;
    const size_t groups = output.size() - distincts - 1, gid = output.size() - 1;
    if (!output[gid] ||
            output[gid]->data_type() != d::LogicalType::INTEGER || output[gid]->nullable() ||
            output[gid]->type_annotations() || output[gid]->data_type().HasAlias()) return false;
    for (size_t i = 0; i < groups; ++i) if (!distinct_integer(output[i])) return false;
    for (size_t i = groups; i < gid; ++i) if (!distinct_integer(output[i]) || !output[i]->nullable()) return false;
    auto access = c::CurrentAccess::get();
    const auto actual_input = [&](const auto &arg) {
        return std::any_of(input.begin(),input.end(),[&](const auto &field) {
            return distinct_integer(field) && field->expr_id() == arg->expr_id() &&
                field->data_type().EqualsIncludingCollation(arg->data_type()) && (!field->nullable() || arg->nullable());
        });
    };
    std::vector<c::Expression::Ptr> active;
    for (size_t row = 0; row < distincts; ++row) {
        if (rows[row].size() != output.size() || !integer_literal(rows[row][gid], int32_t(row+1))) return false;
        for (size_t i = 0; i < groups; ++i) {
            const auto key = access.cast<const c::AttributeReference>(rows[row][i]);
            if (!key || !distinct_integer(key) || !actual_input(key) || !key->fast_equals(*output[i])) return false;
        }
        for (size_t column = 0; column < distincts; ++column) {
            if (column == row) continue;
            const auto nil = access.cast<const c::Literal>(rows[row][groups+column]);
            if (!nil || !nil->value().IsNull() || !nil->data_type().EqualsIncludingCollation(output[groups+column]->data_type())) return false;
        }
        const auto arg = access.cast<const c::AttributeReference>(rows[row][groups+row]);
        if (!arg || !distinct_integer(arg) || !arg->data_type().EqualsIncludingCollation(output[groups+row]->data_type()) || !actual_input(arg)) return false;
        for (const auto &previous : active) if (previous->semantic_equals(*arg)) return false;
        active.push_back(arg);
    }
    for (size_t i = 0; i < output.size(); ++i)
        for (size_t j = 0; j < i; ++j)
            if (output[i]->expr_id() == output[j]->expr_id()) return false;
    return true;
}
bool native_multi_count_distinct_rewrite(const c::Aggregate &outer) {
    auto access = c::CurrentAccess::get();
    const auto groups = outer.grouping_expressions().size();
    if (outer.aggregate_expressions().size() < groups + 2) return false;
    const auto inner = access.cast<const c::Aggregate>(outer.child());
    const auto expand = inner ? access.cast<const c::Expand>(inner->child()) : c::PlanningBorrow<const c::Expand>{};
    const size_t width = outer.aggregate_expressions().size() + 1;
    if (!expand || !native_multi_count_distinct_expansion(expand->projections(),expand->output(),expand->child()->output()) ||
            expand->output().size() != width || inner->grouping_expressions().size() != width || inner->aggregate_expressions().size() != width) return false;
    const auto keys = expand->output();
    for (size_t i = 0; i < keys.size(); ++i)
        if (!inner->grouping_expressions()[i]->semantic_equals(*keys[i]) ||
                !inner->aggregate_expressions()[i]->fast_equals(*keys[i])) return false;
    for (size_t i = 0; i < groups; ++i)
        if (!outer.grouping_expressions()[i]->fast_equals(*keys[i]) ||
                !outer.aggregate_expressions()[i]->fast_equals(*keys[i])) return false;
    std::vector<c::PlanningBorrow<const c::AggregateExpression>> calls;
    for (size_t i = groups; i < outer.aggregate_expressions().size(); ++i) {
        const auto call = count_result(outer.aggregate_expressions()[i]);
        if (!call) return false;
        calls.push_back(call);
    }
    return native_multi_count_distinct_filters(calls,keys);
}
bool native_multi_count_distinct_filters(const std::vector<c::PlanningBorrow<const c::AggregateExpression>> &calls,
        const c::LogicalPlan::Attributes &keys) {
    const size_t distincts = calls.size();
    if (distincts < 2 || distincts > size_t(std::numeric_limits<int32_t>::max()) || keys.size() < distincts + 1) return false;
    const size_t groups = keys.size() - distincts - 1, gid = keys.size() - 1;
    if (!keys[gid] ||
            keys[gid]->data_type() != d::LogicalType::INTEGER || keys[gid]->nullable() ||
            keys[gid]->type_annotations() || keys[gid]->data_type().HasAlias()) return false;
    for (size_t i = 0; i < gid; ++i) if (!distinct_integer(keys[i])) return false;
    auto access = c::CurrentAccess::get();
    std::vector<bool> seen(distincts,false);
    for (const auto &call : calls) {
        if (!call || call->is_distinct() || !call->filter() ||
                (call->mode() != c::AggregateMode::Complete && call->mode() != c::AggregateMode::Partial) ||
                native_count_role(*call->aggregate_function()) != NativeCountRole::Arguments ||
                call->aggregate_function()->children().size() != 1) return false;
        const auto equal = access.cast<const c::EqualTo>(*call->filter());
        const auto arg = access.cast<const c::AttributeReference>(call->aggregate_function()->children()[0]);
        if (!equal || !equal->binding_matches_input() || !arg || !distinct_integer(arg)) return false;
        size_t index = 0;
        while (index < distincts && !arg->semantic_equals(*keys[groups+index])) ++index;
        if (index == distincts || seen[index] ||
                !((equal->left()->semantic_equals(*keys[gid]) && integer_literal(equal->right(),int32_t(index+1))) ||
                  (equal->right()->semantic_equals(*keys[gid]) && integer_literal(equal->left(),int32_t(index+1))))) return false;
        seen[index] = true;
    }
    return std::all_of(seen.begin(),seen.end(),[](bool value) { return value; });
}

bool native_mixed_multi_count_distinct_input(const c::Aggregate &node) {
    const auto groups = node.grouping_expressions().size();
    if (node.aggregate_expressions().size() < groups + 3) return false;
    for (size_t i = 0; i < groups; ++i)
        if (!c::CurrentAccess::get().cast<const c::AttributeReference>(node.grouping_expressions()[i]) ||
                !distinct_integer(node.grouping_expressions()[i]) ||
                !node.aggregate_expressions()[i]->fast_equals(*node.grouping_expressions()[i])) return false;
    c::Aggregate::AggregateList distinct;
    size_t regulars = 0;
    for (size_t i = groups; i < node.aggregate_expressions().size(); ++i) {
        const auto named = node.aggregate_expressions()[i];
        c::Expression::Ptr result = named;
        while (const auto alias = c::CurrentAccess::get().cast<const c::Alias>(result)) result = alias->child();
        const auto call = c::CurrentAccess::get().cast<const c::AggregateExpression>(result);
        if (!call || call->mode() != c::AggregateMode::Complete || call->filter()) return false;
        if (call->is_distinct()) distinct.push_back(named);
        else if (native_count_role(*call->aggregate_function()) == NativeCountRole::Star || count_result(call)) ++regulars;
        else return false;
    }
    return regulars >= 1 && distinct_count_results(distinct);
}
std::optional<size_t> native_mixed_multi_count_distinct_keys(const c::Expand::Projections &rows,
        const c::LogicalPlan::Attributes &output, const c::LogicalPlan::Attributes &input) {
    if (rows.size() < 3) return {};
    const size_t distincts = rows.size() - 1;
    for (const auto &row : rows) if (row.size() != output.size()) return {};
    auto access = c::CurrentAccess::get();
    for (size_t groups = 0; groups + distincts < output.size(); ++groups) {
        const size_t keys = groups + distincts + 1;
        if (output.size() < keys || !integer_literal(rows[0][keys-1],0)) continue;
        bool valid = true;
        for (size_t i = 0; i < groups; ++i)
            valid &= rows[0][i] && output[i] && rows[0][i]->fast_equals(*output[i]);
        if (!valid) continue;
        for (size_t i = groups; i < groups + distincts; ++i) {
            const auto nil = access.cast<const c::Literal>(rows[0][i]);
            valid &= nil && nil->value().IsNull() && output[i] && nil->data_type().EqualsIncludingCollation(output[i]->data_type());
        }
        c::Expand::Projections distinct_rows;
        for (size_t row = 1; row < rows.size(); ++row) distinct_rows.emplace_back(rows[row].begin(),rows[row].begin()+keys);
        const c::LogicalPlan::Attributes key_output(output.begin(),output.begin()+keys);
        if (!valid || !native_multi_count_distinct_expansion(distinct_rows,key_output,input)) continue;
        for (size_t column = keys; column < output.size(); ++column) {
            const auto arg = access.cast<const c::AttributeReference>(rows[0][column]);
            if (!arg || !distinct_integer(arg) || !distinct_integer(output[column]) || !output[column]->nullable() ||
                    !arg->data_type().EqualsIncludingCollation(output[column]->data_type()) ||
                    std::none_of(input.begin(),input.end(),[&](const auto &field) {
                        return distinct_integer(field) && field->expr_id() == arg->expr_id() &&
                            field->data_type().EqualsIncludingCollation(arg->data_type()) && (!field->nullable() || arg->nullable());
                    })) { valid = false; break; }
            for (size_t i = 0; i < column; ++i) valid &= output[i]->expr_id() != output[column]->expr_id();
            for (size_t row = 1; row < rows.size(); ++row) {
                const auto nil = access.cast<const c::Literal>(rows[row][column]);
                valid &= nil && nil->value().IsNull() && nil->data_type().EqualsIncludingCollation(output[column]->data_type());
            }
        }
        if (valid) return keys;
    }
    return {};
}
bool native_mixed_multi_count_distinct_expansion(const c::Expand::Projections &rows,
        const c::LogicalPlan::Attributes &output, const c::LogicalPlan::Attributes &input) {
    return native_mixed_multi_count_distinct_keys(rows,output,input).has_value();
}
bool native_mixed_multi_count_distinct_regular(const c::AggregateExpression &call, const c::Expand::Projections &rows,
        const c::LogicalPlan::Attributes &output, const c::LogicalPlan::Attributes &input) {
    const auto keys = native_mixed_multi_count_distinct_keys(rows,output,input);
    if (!keys || call.is_distinct() || call.filter()) return false;
    const auto function = call.aggregate_function();
    if (native_count_role(*function) == NativeCountRole::Star) return true;
    const auto args = function->children();
    return native_count_role(*function) == NativeCountRole::Arguments && args.size() == 1 &&
        std::any_of(output.begin()+*keys,output.end(),[&](const auto &column) { return args[0]->fast_equals(*column); });
}
bool native_mixed_multi_count_distinct_filters(d::Connection &connection,
        const std::vector<c::PlanningBorrow<const c::AggregateExpression>> &calls, const c::LogicalPlan::Attributes &input, size_t groups) {
    if (groups > input.size() || calls.size() < 3) return false;
    std::vector<c::PlanningBorrow<const c::AggregateExpression>> counts, firsts;
    for (const auto &call : calls) {
        if (!call || call->is_distinct() || !call->filter() ||
                (call->mode() != c::AggregateMode::Complete && call->mode() != c::AggregateMode::Partial)) return false;
        (native_count_role(*call->aggregate_function()) == NativeCountRole::Arguments ? counts : firsts).push_back(call);
    }
    if (counts.size() < 2 || firsts.empty() || counts.size() > input.size() - groups ||
            input.size() - groups - counts.size() <= 1) return false;
    const size_t gid = groups + counts.size(), regular = gid + 1;
    for (size_t i = regular; i < input.size(); ++i)
        if (!input[i] || input[i]->data_type() != d::LogicalType::BIGINT || input[i]->type_annotations() || input[i]->data_type().HasAlias()) return false;
    for (const auto &call : firsts) {
        const auto function = call->aggregate_function();
        const auto first = native_first_ignore_nulls(connection,*function);
        const auto equal = c::CurrentAccess::get().cast<const c::EqualTo>(*call->filter());
        if (!first || !*first || function->children().size() != 1 ||
                std::none_of(input.begin()+regular,input.end(),[&](const auto &column) { return function->children()[0]->fast_equals(*column); }) || !equal || !equal->binding_matches_input() ||
                !((equal->left()->semantic_equals(*input[gid]) && integer_literal(equal->right(),0)) ||
                  (equal->right()->semantic_equals(*input[gid]) && integer_literal(equal->left(),0)))) return false;
    }
    const c::LogicalPlan::Attributes keys(input.begin(),input.begin()+regular);
    return native_multi_count_distinct_filters(counts,keys);
}
bool native_mixed_multi_count_distinct_inner(const c::Aggregate &inner) {
    auto access = c::CurrentAccess::get();
    const auto expand = access.cast<const c::Expand>(inner.child());
    const auto keys = expand ? native_mixed_multi_count_distinct_keys(expand->projections(),expand->output(),expand->child()->output()) : std::optional<size_t>{};
    if (!keys || inner.grouping_expressions().size() != *keys || inner.aggregate_expressions().size() <= *keys) return false;
    for (size_t i = 0; i < *keys; ++i)
        if (!inner.grouping_expressions()[i]->fast_equals(*expand->output()[i]) ||
                !inner.aggregate_expressions()[i]->fast_equals(*expand->output()[i])) return false;
    for (size_t i = *keys; i < inner.aggregate_expressions().size(); ++i) {
        c::Expression::Ptr regular = inner.aggregate_expressions()[i];
        while (const auto alias = access.cast<const c::Alias>(regular)) regular = alias->child();
        const auto call = access.cast<const c::AggregateExpression>(regular);
        if (!call || call->mode() != c::AggregateMode::Complete ||
                !native_mixed_multi_count_distinct_regular(*call,expand->projections(),expand->output(),expand->child()->output())) return false;
    }
    return true;
}
bool native_mixed_multi_count_distinct_rewrite(d::Connection &connection, const c::Aggregate &outer) {
    auto access = c::CurrentAccess::get();
    const auto groups = outer.grouping_expressions().size();
    if (outer.aggregate_expressions().size() < groups + 3) return false;
    const auto inner = access.cast<const c::Aggregate>(outer.child());
    if (!inner || !native_mixed_multi_count_distinct_inner(*inner) || inner->output().size() < groups + 4) return false;
    for (size_t i = 0; i < groups; ++i)
        if (!outer.grouping_expressions()[i]->fast_equals(*inner->output()[i]) ||
                !outer.aggregate_expressions()[i]->fast_equals(*inner->output()[i])) return false;
    std::vector<c::PlanningBorrow<const c::AggregateExpression>> calls;
    size_t defaults = 0;
    for (size_t i = groups; i < outer.aggregate_expressions().size(); ++i) {
        c::Expression::Ptr result = outer.aggregate_expressions()[i];
        while (const auto alias = access.cast<const c::Alias>(result)) result = alias->child();
        if (const auto coalesce = access.cast<const c::Coalesce>(result)) {
            const auto children = coalesce->children();
            const auto zero = children.size() == 2 ? access.cast<const c::Literal>(children[1]) : c::PlanningBorrow<const c::Literal>{};
            if (!zero || zero->data_type() != d::LogicalType::BIGINT || zero->value().IsNull() || zero->value().GetValue<int64_t>() != 0) return false;
            result = children[0]; ++defaults;
            const auto call = access.cast<const c::AggregateExpression>(result);
            if (!call || native_first_ignore_nulls(connection,*call->aggregate_function()) != std::optional<bool>(true)) return false;
        }
        const auto call = access.cast<const c::AggregateExpression>(result);
        if (!call) return false;
        calls.push_back(call);
    }
    const auto distincts = std::count_if(calls.begin(),calls.end(),[](const auto &call) {
        return native_count_role(*call->aggregate_function()) == NativeCountRole::Arguments;
    });
    return defaults == calls.size() - size_t(distincts) && defaults >= 1 &&
        native_mixed_multi_count_distinct_filters(connection,calls,inner->output(),groups);
}

std::string native_aggregate_definition_identity(d::Connection &connection,const c::NativeAggregateFunction &function) {
    auto access = execution::CurrentAccess::get();
    if(!function.binding_matches_input())throw std::invalid_argument("Native aggregate state arguments require rebinding");
    const auto definition=access.cast<const Definition>(function.definition());
    if(!definition)throw std::invalid_argument("Unported native aggregate state definition provider");
    // The private semantic owner authenticates both snapshots and environment.
    // A caller-supplied virtual metadata interface cannot mint this identity.
    (void)definition->restore(connection,false);
    (void)definition->restore(connection,true);
    return definition_identity(*definition);
}
NativeCountRole native_count_role(const catalyst::AggregateFunction &function) {
    const auto *native = dynamic_cast<const catalyst::NativeAggregateFunction *>(&function);
    if (!native || !native->binding_matches_input()) return NativeCountRole::None;
    const auto *definition = dynamic_cast<const Definition *>(&*native->definition());
    if (!definition) return NativeCountRole::None;
    const auto role = definition->count_role();
    if (role == NativeCountRole::Arguments && native->children().size() == 1) return role;
    if (role == NativeCountRole::Star && native->children().empty()) return role;
    return NativeCountRole::None;
}
std::optional<bool> native_first_ignore_nulls(duckdb::Connection &connection, const catalyst::AggregateFunction &function) {
    auto access = execution::CurrentAccess::get();
    const auto *native = dynamic_cast<const catalyst::NativeAggregateFunction *>(&function);
    if (!native || !native->binding_matches_input() || native->children().size()!=1) return {};
    const auto *definition = dynamic_cast<const Definition *>(&*native->definition());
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
bool native_boolean_first(duckdb::Connection &connection,const catalyst::AggregateFunction &function) {
    return function.children().size()==1 && function.data_type()==duckdb::LogicalType::BOOLEAN &&
        function.children()[0]->data_type()==duckdb::LogicalType::BOOLEAN &&
        !function.type_annotations() && !function.children()[0]->type_annotations() &&
        native_first_ignore_nulls(connection,function)==std::optional<bool>(false);
}
bool native_metadata_only_aggregate(duckdb::Connection &connection, const catalyst::AggregateFunction &function) {
    const auto *native = dynamic_cast<const catalyst::NativeAggregateFunction *>(&function);
    if (!native) return false;
    const auto *definition = dynamic_cast<const Definition *>(&*native->definition());
    if (!definition) return false;
    // Only this private owner can authenticate the bound definition. Once
    // identified, malformed snapshots/environment changes must not be hidden.
    if (!native->binding_matches_input()) throw std::invalid_argument("metadata-only aggregate arguments require rebinding");
    auto actual = definition->restore(connection, false);
    if (native->children().size() != 1) return false;
    if (native_first_ignore_nulls(connection, function).has_value()) return true;
    bool qualified = false;
    connection.context->RunFunctionInTransaction([&] {
        auto matches = [&](duckdb::AggregateFunctionSet functions) {
            const auto type = native->children()[0]->data_type();
            auto builtin = functions.GetFunctionByArguments(*connection.context, {type});
            duckdb::vector<duckdb::unique_ptr<duckdb::Expression>> children;
            children.push_back(duckdb::make_uniq<duckdb::BoundReferenceExpression>(type, 0));
            auto expected = duckdb::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(children));
            if (!(actual->Function().GetCallbacks() == expected->Function().GetCallbacks()) ||
                    !(actual->Function().GetProperties() == expected->Function().GetProperties()) ||
                    !actual->GetReturnType().EqualsIncludingCollation(expected->GetReturnType()) ||
                    actual->IsDistinct() || actual->GetFilter() || actual->GetOrderBys() ||
                    actual->GetChildren().size() != expected->GetChildren().size() ||
                    bool(actual->BindInfo()) != bool(expected->BindInfo())) return false;
            for (size_t index = 0; index < actual->GetChildren().size(); ++index) {
                if (!actual->GetChildren()[index]->Equals(*expected->GetChildren()[index])) return false;
            }
            return !actual->BindInfo() || actual->BindInfo()->Equals(*expected->BindInfo());
        };
        qualified = matches(duckdb::MinFun::GetFunctions()) || matches(duckdb::MaxFun::GetFunctions()) ||
            matches(duckdb::FirstFun::GetFunctions()) || matches(duckdb::LastFun::GetFunctions());
    });
    return qualified;
}

catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_min_by(duckdb::Connection &connection,
    catalyst::Expression::Ptr value, catalyst::Expression::Ptr ordering) {
    return bind_function(connection,{std::move(value),std::move(ordering)},"arg_min_null",ResultPolicy::PreserveFirstOfTwo);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_max(duckdb::Connection &connection, catalyst::Expression::Ptr child) {
    return bind_function(connection, {std::move(child)}, "max", ResultPolicy::PreserveArgument);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_first(duckdb::Connection &connection, catalyst::Expression::Ptr child, bool ignore_nulls) {
    return bind_function(connection, {std::move(child)}, ignore_nulls ? "any_value" : "first", ResultPolicy::PreserveArgument);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_count(duckdb::Connection &connection, catalyst::Expression::Ptr child) {
    return bind_function(connection, {std::move(child)}, "count", ResultPolicy::Count);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_count_star(duckdb::Connection &connection) {
    return bind_function(connection, {}, "count_star", ResultPolicy::Count);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_catalyst_aggregate(
        duckdb::Connection &connection, const std::string &name, catalyst::Expression::Children children) {
    if (name == "count") {
        if (children.empty()) throw std::invalid_argument("Native Count requires at least one argument");
        return bind_function(connection,std::move(children),name,ResultPolicy::Count);
    }
    if (name == "count_star") {
        if (!children.empty()) throw std::invalid_argument("Native CountStar cannot have arguments");
        return bind_native_count_star(connection);
    }
    // PG already authenticates its builtin instruction. The native owner binds,
    // snapshots and revalidates the actual definition, including state export.
    // Do not infer support merely from the instruction name.
    return bind_function(connection,std::move(children),name,
        name == "min" || name == "max" ? ResultPolicy::PreserveArgument : ResultPolicy::BoundType,true);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_sum(duckdb::Connection &connection, catalyst::Expression::Ptr child) {
    return bind_function(connection, {std::move(child)}, "sum", ResultPolicy::BoundType);
}
bool native_decimal_sum_qualified(d::Connection &connection, const c::AggregateFunction &function) {
    auto access = c::CurrentAccess::get();
    const auto *native = dynamic_cast<const c::NativeAggregateFunction *>(&function);
    if (!native || !native->binding_matches_input() || native->children().size() != 1) return false;
    const auto definition = access.cast<const Definition>(native->definition());
    if (!definition || !definition->builtin_sum() || definition->raw_sum_type()) return false;
    const auto input = native->children()[0];
    const auto type = input->data_type();
    if (type.HasAlias() || input->type_annotations() || type.id() != d::LogicalTypeId::DECIMAL ||
        d::DecimalType::GetWidth(type) > 8 ||
        !native->data_type().EqualsIncludingCollation(d::LogicalType::DECIMAL(38, d::DecimalType::GetScale(type))) ||
        native->type_annotations()) return false;
    // A once-qualified definition changing environment is a real bind error.
    (void)definition->restore(connection, false);
    return true;
}
c::PlanningBorrow<const c::NativeAggregateFunction> bind_native_unscaled_decimal_sum(d::Connection &connection,
        const c::PlanningBorrow<const c::UnscaledValue> &input, const c::AggregateFunction &original) {
    if (!native_decimal_sum_qualified(connection, original) || !input || !input->binding_matches_input() ||
        original.children().size() != 1 || input->child() != original.children()[0])
        throw std::invalid_argument("unscaled Sum requires its qualified original decimal input");
    (void)restore_native_unscaled_value(connection, *input);
    const auto precision = d::DecimalType::GetWidth(input->child()->data_type());
    const auto raw = precision <= 4 ? d::LogicalType::SMALLINT : d::LogicalType::INTEGER;
    std::vector<c::AnnotatedType> arguments{c::AnnotatedType(d::LogicalType::BIGINT)};
    auto expression = bind_sum_template(connection, arguments, raw);
    const auto facts = native_aggregate_properties(*expression);
    const c::AnnotatedType result(expression->GetReturnType());
    auto snapshot = snapshot_native_expression(connection, *expression);
    auto state = export_native_aggregate_state(connection, std::move(expression));
    auto state_snapshot = snapshot_native_expression(connection, *state);
    auto access = c::CurrentAccess::get();
    const auto definition = c::NodeFactory<Definition>::make(access, std::string("sum"), std::move(arguments), result, true,
        c::PlanningBorrow<const c::Literal>{}, facts, std::move(snapshot), std::move(state_snapshot), NativeCountRole::None, true,
        std::optional<d::LogicalType>(raw));
    return c::NodeFactory<c::NativeAggregateFunction>::make(access, c::Expression::Children{input}, definition);
}
catalyst::PlanningBorrow<const catalyst::Aggregate> prepare_native_aggregate_grouping(duckdb::Connection &connection,
    const catalyst::PlanningBorrow<const catalyst::Aggregate> &aggregate) {
    auto access = execution::CurrentAccess::get();
    namespace c = catalyst;
    if (!aggregate || !aggregate->resolved()) throw std::invalid_argument("Native grouping preparation requires a resolved Aggregate");
    struct Replacement { c::Expression::Ptr original, key, representative; };
    std::vector<Replacement> replacements;
    c::Expression::Children groups;
    for (const auto &group : aggregate->grouping_expressions()) {
        if (!group->deterministic()) throw std::invalid_argument("Native grouping preparation requires PullOutNondeterministic first");
        c::Expression::Ptr underlying=group;
        while (const auto alias=access.cast<const c::Alias>(underlying)) underlying=alias->child();
        if (auto apply = access.cast<const c::ApplyFunctionExpression>(underlying)) {
            if (is_native_grouping_callable(*apply->function())) { groups.push_back(group); continue; }
        }
        const auto found = std::find_if(replacements.begin(),replacements.end(),[&](const auto &item){
            return item.original->semantic_equals(*group);
        });
        if (found != replacements.end()) { groups.push_back(found->key); continue; }
        const auto callable = bind_native_grouping_callable(connection,c::AnnotatedType(group->data_type(),group->type_annotations()));
        if (!callable) { groups.push_back(group); continue; }
        auto key = c::NodeFactory<c::ApplyFunctionExpression>::make(access, *callable,c::Expression::Children{group});
        c::Expression::Ptr representative = bind_native_first(connection,group,false)->to_aggregate_expression();
        // A keyed group is nonempty. First's general empty-global contract
        // remains nullable; only this group-reference result inherits its input.
        if (!group->nullable()) representative = c::NodeFactory<c::KnownNotNull>::make(access, representative);
        replacements.push_back({group,key,representative}); groups.push_back(key);
    }
    if (replacements.empty()) return aggregate;
    std::function<c::Expression::Ptr(const c::Expression::Ptr &)> rewrite;
    rewrite = [&](const c::Expression::Ptr &node) -> c::Expression::Ptr {
        // Native BaseSelectBinder::TryBindGroup does not bind group references
        // while inside an existing aggregate (including its FILTER arguments).
        if (access.cast<const c::AggregateExpression>(node)) return node;
        for (const auto &item : replacements)
            if (node->semantic_equals(*item.original)) return item.representative;
        return node->map_children([&](const auto &child){ return rewrite(child); });
    };
    c::Aggregate::AggregateList outputs;
    for (const auto &output : aggregate->aggregate_expressions()) {
        const auto expression = rewrite(output);
        auto named = access.cast<const c::NamedExpression>(expression);
        if (!named) named = c::NodeFactory<c::Alias>::make(access, expression,output->name(),output->expr_id(),output->qualifier(),output->metadata());
        outputs.push_back(std::move(named));
    }
    return c::NodeFactory<c::Aggregate>::make(access, std::move(groups),std::move(outputs),aggregate->child(),aggregate->hint());
}
duckdb::unique_ptr<duckdb::BoundAggregateExpression> restore_native_aggregate_function(duckdb::Connection &connection,
    const catalyst::NativeAggregateFunction &function, bool state) {
    if (!function.binding_matches_input()) throw std::invalid_argument("Native aggregate arguments require rebinding");
    const auto *definition = dynamic_cast<const Definition *>(&*function.definition());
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
} // namespace lemo
