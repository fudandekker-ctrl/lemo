#include "udf_context.hpp"
#include "expression_comparison.hpp"
#include <duckdb/main/connection.hpp>
#include <duckdb/common/types/hugeint.hpp>
#include <duckdb/function/aggregate/distributive_functions.hpp>
#include <core_functions/aggregate/distributive_functions.hpp>
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/aggregate_function_catalog_entry.hpp>
#include "lemo/plan/native_aggregate.hpp"
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include <duckdb/function/function_binder.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/function/aggregate/distributive_function_utils.hpp>
#include "lemo/native_planning/catalyst_aggregate.hpp"
#include "lemo/native_planning/detail/aggregate_restoration.hpp"
#include <duckdb/planner/expression/bound_conjunction_expression.hpp>
#include <duckdb/planner/expression/bound_operator_expression.hpp>
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_callable.hpp"
#include "lemo/native_planning/catalyst_collation.hpp"
#include "lemo/catalyst/expressions/apply_function_expression.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression_binder.hpp>
#include <duckdb/common/type_visitor.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <type_traits>
#include <algorithm>
#include <limits>
#include "lemo/catalyst/expressions/literal.hpp"
#include "lemo/catalyst/expressions/coalesce.hpp"
#include "lemo/catalyst/expressions/conditional_expressions.hpp"
#include "lemo/catalyst/expressions/constraint_expressions.hpp"
#include "lemo/catalyst/expressions/boolean_expressions.hpp"
namespace lemo {
namespace {
namespace d = duckdb; namespace c = catalyst;
d::AggregateFunction system_aggregate(d::ClientContext &context, const std::string &name,
        const d::vector<d::LogicalType> &types) {
    auto &entry = d::Catalog::GetEntry<d::AggregateFunctionCatalogEntry>(context,
        d::QualifiedName("system", "main", d::Identifier(name)));
    return *entry.functions.GetFunctionByArguments(context, types);
}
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
// Only uncollated VARCHAR needs a dialect choice. Other types, including
// explicitly collated strings, keep DuckDB's own BindMinMax overloads.
enum class TextExtremum { Min, Max };
constexpr udf::LogicalUdf<TextExtremum> text_extrema[] = {
    {TextExtremum::Min, "MIN", 1, 1}, {TextExtremum::Max, "MAX", 1, 1}};
constexpr auto native_order = udf::DialectSet::where([](const auto &p) {
    return p.comparison.ordering == ComparisonKeyPolicy::NativeCollation;
});
constexpr auto keyed_order = udf::DialectSet::where([](const auto &p) {
    return p.comparison.ordering == ComparisonKeyPolicy::RtrimSpace;
});
constexpr udf::PhysicalUdf<TextExtremum, const char *> text_providers[] = {
    {TextExtremum::Min, "min", {udf::Domain::Standard, native_order}},
    {TextExtremum::Max, "max", {udf::Domain::Standard, native_order}},
    // Share the existing MinBy/MaxBy kernels, including for windows.
    // A NULL input always yields a NULL ordering key, which they skip.
    {TextExtremum::Min, "arg_min_null", {udf::Domain::Standard, keyed_order}},
    {TextExtremum::Max, "arg_max_null", {udf::Domain::Standard, keyed_order}},
};
static_assert(udf::complete(text_extrema, text_providers));
std::optional<TextExtremum> text_extremum(const std::string &name, const std::vector<c::AnnotatedType> &types) {
    if ((name != "min" && name != "max") || types.size() != 1 ||
        types[0].native_type.id() != d::LogicalTypeId::VARCHAR ||
        !d::StringType::GetCollation(types[0].native_type).empty()) return {};
    return name == "min" ? TextExtremum::Min : TextExtremum::Max;
}
d::unique_ptr<d::BoundAggregateExpression> bind_sum_template(d::Connection &connection,
    const std::vector<c::AnnotatedType> &types, const std::optional<d::LogicalType> &raw_type = {});
d::unique_ptr<d::BoundAggregateExpression> bind_template(d::Connection &connection, const std::string &name, const std::vector<c::AnnotatedType> &types, bool last_ignore_nulls = false) {
    if (name == "sum") return bind_sum_template(connection, types);
    d::vector<d::unique_ptr<d::Expression>> arguments;
    for (size_t index = 0; index < types.size(); ++index)
        arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(types[index].native_type, index));
    if (name == "collect_list" || name == "collect_set") {
        if (types.size() != 1 || !types[0].native_type.IsComplete())
            throw std::invalid_argument("native collection aggregate requires one prepared value");
        // The set kernel encodes raw values, including nested leaves. A
        // session collation can change equality even on an untagged VARCHAR.
        if (name == "collect_set" && d::TypeVisitor::Contains(types[0].native_type, [&](const d::LogicalType &type) {
                if (type.id() == d::LogicalTypeId::SQLNULL) return false;
                if (type.HasAlias() || type.id() == d::LogicalTypeId::MAP || type.id() == d::LogicalTypeId::UNION ||
                    (type.id() == d::LogicalTypeId::VARCHAR &&
                        (!d::StringType::GetCollation(type).empty() || !native_direct_hash_key(connection, type)))) return true;
                switch (type.InternalType()) {
                case d::PhysicalType::BOOL: case d::PhysicalType::INT8: case d::PhysicalType::INT16:
                case d::PhysicalType::INT32: case d::PhysicalType::INT64: case d::PhysicalType::INT128:
                case d::PhysicalType::UINT8: case d::PhysicalType::UINT16: case d::PhysicalType::UINT32:
                case d::PhysicalType::UINT64: case d::PhysicalType::UINT128: case d::PhysicalType::FLOAT:
                case d::PhysicalType::DOUBLE: case d::PhysicalType::VARCHAR: case d::PhysicalType::INTERVAL:
                case d::PhysicalType::STRUCT: case d::PhysicalType::LIST: case d::PhysicalType::ARRAY: return false;
                default: return true;
                }
            })) throw std::invalid_argument("native CollectSet requires builtin binary-stable non-MAP values");
        auto normalized = types[0].native_type;
        if (d::ExpressionBinder::ContainsNullType(normalized)) {
            // Native list segments need a physical leaf type. Use the same
            // NullType normalization as the native SQL binder, including nested
            // NULL leaves; every value-carrying type and value is preserved.
            normalized = d::ExpressionBinder::ExchangeNullType(normalized);
            arguments[0] = d::BoundCastExpression::AddDefaultCastToType(std::move(arguments[0]), normalized);
        }
        d::unique_ptr<d::BoundAggregateExpression> result;
        connection.context->RunFunctionInTransaction([&] {
            auto builtin = system_aggregate(*connection.context, name, {normalized});
            result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(arguments));
        });
        return result;
    }
    if (name == "var_samp" || name == "var_samp_nan" || name == "stddev_samp" || name == "stddev_samp_nan" ||
        name == "kurtosis_pop" || name == "kurtosis_pop_nan" || name == "product" || name == "skewness_pop" || name == "skewness_pop_nan") {
        if (types.size() != 1 || !types[0].native_type.IsNumeric())
            throw std::invalid_argument(name == "product" ? "native Product requires one prepared numeric value" :
                "native moment aggregate requires one prepared numeric value");
        d::unique_ptr<d::BoundAggregateExpression> result;
        connection.context->RunFunctionInTransaction([&] {
            auto builtin = system_aggregate(*connection.context, name, {d::LogicalType::DOUBLE});
            result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(arguments));
        });
        return result;
    }
    if (name == "covar_samp" || name == "covar_samp_nan" || name == "corr" || name == "corr_null") {
        if (types.size() != 2 || !types[0].native_type.IsNumeric() || !types[1].native_type.IsNumeric())
            throw std::invalid_argument("native paired statistic requires two prepared numeric values");
        d::unique_ptr<d::BoundAggregateExpression> result;
        connection.context->RunFunctionInTransaction([&] {
            auto builtin = system_aggregate(*connection.context, name, {d::LogicalType::DOUBLE, d::LogicalType::DOUBLE});
            result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(arguments));
        });
        return result;
    }
    if (name == "avg") {
        if (types.size() != 1) throw std::invalid_argument("native Average requires one prepared value");
        d::unique_ptr<d::BoundAggregateExpression> result;
        connection.context->RunFunctionInTransaction([&] {
            auto builtin = system_aggregate(*connection.context, name, {types[0].native_type});
            result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(arguments));
        });
        return result;
    }
    if (name == "min" || name == "max" || name == "bool_and" || name == "bool_or") {
        if (types.size() != 1) throw std::invalid_argument("native Min/Max/Boolean aggregate requires one value");
        const auto kind = text_extremum(name, types);
        const std::string physical = kind ? udf::select(udf::lookup(text_extrema, *kind), types.size(),
            binding_detail::udf_facts(connection), text_providers) : name;
        d::vector<d::LogicalType> signature{types[0].native_type};
        if (native_extremum_by_aggregate(physical)) {
            // As in DuckDB BindMinMax, both expressions refer to slot zero.
            // Export and combine the winning original value together with its key.
            arguments.push_back(binding_detail::binary_key_template(connection, types[0].native_type,
                ComparisonKeyUse::Ordering));
            signature.push_back(d::LogicalType::BLOB);
        }
        d::unique_ptr<d::BoundAggregateExpression> result;
        connection.context->RunFunctionInTransaction([&] {
            if (name == "min" || name == "max") {
                auto builtin = system_aggregate(*connection.context, physical, signature);
                result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(arguments));
            } else {
                if (types[0].native_type.id() != d::LogicalTypeId::BOOLEAN &&
                    types[0].native_type.id() != d::LogicalTypeId::SQLNULL)
                    throw std::invalid_argument("native Boolean aggregate requires its prepared Boolean value");
                auto builtin = system_aggregate(*connection.context, name, {d::LogicalType::BOOLEAN});
                result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(arguments));
            }
        });
        return result;
    }
    if (name == "first" || name == "any_value") {
        if (types.size() != 1) throw std::invalid_argument("native First requires one prepared value");
        d::unique_ptr<d::BoundAggregateExpression> result;
        connection.context->RunFunctionInTransaction([&] {
            auto builtin = system_aggregate(*connection.context, name, {types[0].native_type});
            result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(arguments));
        });
        return result;
    }
    if (native_extremum_by_aggregate(name)) {
        if (types.size() != 2) throw std::invalid_argument("native MinBy/MaxBy requires a value and ordering");
        d::unique_ptr<d::BoundAggregateExpression> result;
        connection.context->RunFunctionInTransaction([&] {
            auto builtin = system_aggregate(*connection.context, name, {types[0].native_type, types[1].native_type});
            result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(arguments));
        });
        return result;
    }
    if (native_bitwise_aggregate(name)) {
        if(types.size()!=1 || !types[0].native_type.IsIntegral())
            throw std::invalid_argument("native bit aggregate requires one prepared integral operand");
        d::unique_ptr<d::BoundAggregateExpression> result;
        connection.context->RunFunctionInTransaction([&] {
            auto builtin = system_aggregate(*connection.context, name, {types[0].native_type});
            result=d::FunctionBinder(*connection.context).BindAggregateFunction(builtin,std::move(arguments));
        });
        return result;
    }
    if (native_regression_aggregate(name)) {
        if(arguments.size()!=2)throw std::invalid_argument("native regression aggregate requires its (y, x) pair");
        for(const auto &type:types)
            if(!type.native_type.IsNumeric())
                throw std::invalid_argument("native regression aggregate requires prepared numeric operands");
        // Resolve through the system catalog so a same-name UDAF cannot shadow the builtin.
        d::unique_ptr<d::BoundAggregateExpression> result;
        connection.context->RunFunctionInTransaction([&] {
            auto builtin = system_aggregate(*connection.context, name, {d::LogicalType::DOUBLE, d::LogicalType::DOUBLE});
            result=d::FunctionBinder(*connection.context).BindAggregateFunction(builtin,std::move(arguments));
        });
        return result;
    }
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
    if (name == "last") {
        if (arguments.size() != 1) throw std::invalid_argument("native Last requires one prepared value");
        d::unique_ptr<d::BoundAggregateExpression> result;
        connection.context->RunFunctionInTransaction([&] {
            auto builtin = system_aggregate(*connection.context, last_ignore_nulls ? "last_non_null" : "last",
                {types[0].native_type});
            result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(arguments));
        });
        return result;
    }
    if (last_ignore_nulls) throw std::invalid_argument("native Last NULL policy belongs only to Last");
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
        const std::vector<c::AnnotatedType> &types, const std::optional<d::LogicalType> &raw_type) {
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
d::unique_ptr<d::BoundAggregateExpression> bind_statistical_template(d::Connection &connection,
        const std::string &name,const std::vector<c::AnnotatedType> &types,
        const std::optional<d::LogicalType> &raw_sum_type) {
    if(name=="sum")return bind_sum_template(connection,types,raw_sum_type);
    d::vector<d::unique_ptr<d::Expression>> arguments;
    d::vector<d::LogicalType> inputs;
    for(size_t i=0;i<types.size();++i) {
        inputs.push_back(types[i].native_type);
        arguments.push_back(d::make_uniq<d::BoundReferenceExpression>(types[i].native_type,i));
    }
    d::unique_ptr<d::BoundAggregateExpression> result;
    connection.context->RunFunctionInTransaction([&] {
        const auto signature = name == "avg" ? inputs :
            d::vector<d::LogicalType>(inputs.size(), d::LogicalType::DOUBLE);
        auto builtin = system_aggregate(*connection.context, name, signature);
        result = d::FunctionBinder(*connection.context).BindAggregateFunction(builtin, std::move(arguments));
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
// Catalyst consumes the policy literal before binding. The aggregate
// definition still owns the exact native name, bind data and state identity.
enum class Statistic { Skewness, CovarSamp, Corr, VarSamp, StddevSamp, Kurtosis };
constexpr udf::LogicalUdf<Statistic> stats_logical[] = {
    {Statistic::Skewness, "SKEWNESS", 1, 1, udf::domains(udf::Domain::NullOnUndefined, udf::Domain::NativeOnUndefined)},
    {Statistic::CovarSamp, "COVAR_SAMP", 2, 2, udf::domains(udf::Domain::NullOnUndefined, udf::Domain::NativeOnUndefined)},
    {Statistic::Corr, "CORR", 2, 2, udf::domains(udf::Domain::Standard, udf::Domain::NullOnUndefined, udf::Domain::NativeOnUndefined)},
    {Statistic::VarSamp, "VAR_SAMP", 1, 1, udf::domains(udf::Domain::NullOnUndefined, udf::Domain::NativeOnUndefined)},
    {Statistic::StddevSamp, "STDDEV_SAMP", 1, 1, udf::domains(udf::Domain::NullOnUndefined, udf::Domain::NativeOnUndefined)},
    {Statistic::Kurtosis, "KURTOSIS", 1, 1, udf::domains(udf::Domain::NullOnUndefined, udf::Domain::NativeOnUndefined)},
};
constexpr udf::PhysicalUdf<Statistic, const char *> stats_physical[] = {
    {Statistic::Skewness, "skewness_pop", {udf::Domain::NullOnUndefined}},
    {Statistic::Skewness, "skewness_pop_nan", {udf::Domain::NativeOnUndefined}},
    {Statistic::CovarSamp, "covar_samp", {udf::Domain::NullOnUndefined}},
    {Statistic::CovarSamp, "covar_samp_nan", {udf::Domain::NativeOnUndefined}},
    // Explicit singleton policy is independent of the dialect default.
    {Statistic::Corr, "corr_null", {udf::Domain::Standard,
        udf::DialectSet::where([](const auto &p) { return p.single_pair == SinglePairCorrelation::Null; })}},
    {Statistic::Corr, "corr", {udf::Domain::Standard,
        udf::DialectSet::where([](const auto &p) { return p.single_pair == SinglePairCorrelation::Native; })}},
    {Statistic::Corr, "corr_null", {udf::Domain::NullOnUndefined}},
    {Statistic::Corr, "corr", {udf::Domain::NativeOnUndefined}},
    {Statistic::VarSamp, "var_samp", {udf::Domain::NullOnUndefined}},
    {Statistic::VarSamp, "var_samp_nan", {udf::Domain::NativeOnUndefined}},
    {Statistic::StddevSamp, "stddev_samp", {udf::Domain::NullOnUndefined}},
    {Statistic::StddevSamp, "stddev_samp_nan", {udf::Domain::NativeOnUndefined}},
    {Statistic::Kurtosis, "kurtosis_pop", {udf::Domain::NullOnUndefined}},
    {Statistic::Kurtosis, "kurtosis_pop_nan", {udf::Domain::NativeOnUndefined}},
};
static_assert(udf::complete(stats_logical, stats_physical));
const char *statistic_provider(Statistic kind, size_t arity, udf::Facts facts) {
    return udf::select(udf::lookup(stats_logical, kind), arity, facts, stats_physical);
}
class Definition final : public c::NativeAggregateDefinition {
    using Fields = c::PlanningFields<std::string, c::QualifiedNative<std::vector<c::AnnotatedType>>, c::QualifiedNative<c::AnnotatedType>, bool, cppgc::Member<const c::Literal>, c::QualifiedNative<NativeAggregateProperties>, c::QualifiedNative<NativeExpressionSnapshot>, c::QualifiedNative<NativeExpressionSnapshot>, NativeCountRole, bool, std::optional<c::QualifiedNative<d::LogicalType>>, bool, bool, std::optional<Statistic>, udf::Domain>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<Definition>;
    static GCArgs prepare(c::PlanningOwnerAccess &access, std::string name, std::vector<c::AnnotatedType> arguments,
            c::AnnotatedType result, bool nullable, c::PlanningBorrow<const c::Literal> default_result,
            NativeAggregateProperties facts, NativeExpressionSnapshot function, NativeExpressionSnapshot state, NativeCountRole count_role,
            bool builtin_sum = false, std::optional<d::LogicalType> raw_sum_type = {}, bool last_ignore_nulls = false,
            bool regression_count = false, std::optional<Statistic> statistic = {},
            udf::Domain statistic_domain = udf::Domain::Standard) {
        auto stored_arguments = c::qualify_native(std::move(arguments));
        auto stored_result = c::qualify_native(std::move(result));
        auto stored_default = access.member(default_result);
        auto stored_facts = c::qualify_native(std::move(facts));
        auto stored_function = c::qualify_native(std::move(function));
        auto stored_state = c::qualify_native(std::move(state));
        std::optional<c::QualifiedNative<d::LogicalType>> stored_raw;
        if (raw_sum_type) stored_raw.emplace(c::qualify_native(*raw_sum_type));
        return {Fields(std::make_tuple(std::move(name), std::move(stored_arguments), std::move(stored_result), nullable,
            stored_default, std::move(stored_facts), std::move(stored_function), std::move(stored_state), count_role, builtin_sum, std::move(stored_raw), last_ignore_nulls, regression_count, statistic, statistic_domain))};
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
    bool duplicate_agnostic() const override {
        // Spark EliminateDistinct distinguishes idempotent AND/OR from XOR.
        // These names can only be issued by the fixed integral factory above.
        if(native_bitwise_aggregate(name()))return name()!="bit_xor";
        return fields_.get<5>().get().distinct_dependency == d::AggregateDistinctDependent::NOT_DISTINCT_DEPENDENT;
    }
    bool sort_order_irrelevant() const override {
        // Fixed Spark EliminateSorts admits BitAggregate. Integral bitwise
        // combination is exact; retain the native conservative property itself.
        if(native_bitwise_aggregate(name()))return true;
        // Source EliminateSorts admits Min/Max; BoolAnd/BoolOr replace them
        // over BOOLEAN. These private definitions use the fixed factories.
        // Collated/nested Min/Max can become a two-input arg_min/arg_max;
        // retain sorting for that native representative-selection path.
        const auto &facts=fields_.get<5>().get();
        if(name()=="min" || name()=="max" || name()=="bool_and" || name()=="bool_or")
            return argument_types().size()==1 && facts.argument_types.size()==1 &&
                argument_types()[0].native_type.EqualsIncludingCollation(facts.argument_types[0]) &&
                facts.order_dependency==d::AggregateOrderDependent::NOT_ORDER_DEPENDENT;
        // CountRole is only issued after fixed builtin callbacks and properties
        // match. Do not infer the Spark family qualification from a display name
        // or apply generic NOT_ORDER_DEPENDENT metadata to arbitrary aggregates.
        return fields_.get<8>() != NativeCountRole::None &&
            fields_.get<5>().get().order_dependency == d::AggregateOrderDependent::NOT_ORDER_DEPENDENT;
    }
    bool sort_order_irrelevant(std::optional<int64_t> maximum_rows) const override {
        if(sort_order_irrelevant())return true;
        const auto &facts=fields_.get<5>().get();
        const bool average=name()=="avg";
        if((name()!="sum" && !average) || !maximum_rows || *maximum_rows<0 ||
            argument_types().size()!=1 || facts.argument_types.size()!=1 ||
            (!average && facts.order_dependency!=d::AggregateOrderDependent::NOT_ORDER_DEPENDENT))return false;
        const auto original=argument_types()[0].native_type.id();
        if(original==d::LogicalTypeId::FLOAT || original==d::LogicalTypeId::DOUBLE)return false;
        // Native Sum's NOT_ORDER_DEPENDENT does not certify intermediate
        // overflow. Fixed integer/decimal Average uses the same exact sum and
        // an unsigned count, then divides only during finalization. Preserve
        // Average's conservative native order metadata; the hard LP bound
        // proves every prefix/partial fits and count <= N <= INT64_MAX.
        // Estimated statistics are never sufficient for this proof.
        const auto &type=facts.argument_types[0];
        d::hugeint_t minimum,maximum;
        switch(type.id()) {
        case d::LogicalTypeId::BOOLEAN: minimum=0;maximum=1;break;
        case d::LogicalTypeId::SMALLINT:
            minimum=std::numeric_limits<int16_t>::min();maximum=std::numeric_limits<int16_t>::max();break;
        case d::LogicalTypeId::INTEGER:
            minimum=std::numeric_limits<int32_t>::min();maximum=std::numeric_limits<int32_t>::max();break;
        case d::LogicalTypeId::BIGINT:
            minimum=std::numeric_limits<int64_t>::min();maximum=std::numeric_limits<int64_t>::max();break;
        case d::LogicalTypeId::HUGEINT:
            minimum=d::hugeint_t(std::numeric_limits<int64_t>::min(),0);
            maximum=d::hugeint_t(std::numeric_limits<int64_t>::max(),std::numeric_limits<uint64_t>::max());break;
        case d::LogicalTypeId::DECIMAL:
            maximum=d::Hugeint::POWERS_OF_TEN[d::DecimalType::GetWidth(type)]-d::hugeint_t(1);
            minimum=-maximum;break;
        default:return false;
        }
        d::hugeint_t lower,upper;
        const d::hugeint_t rows(*maximum_rows);
        if(!d::Hugeint::TryMultiply(minimum,rows,lower) ||
            !d::Hugeint::TryMultiply(maximum,rows,upper))return false;
        const auto physical=type.InternalType();
        if(physical==d::PhysicalType::BOOL || physical==d::PhysicalType::INT16) {
            if(lower<d::hugeint_t(std::numeric_limits<int64_t>::min()) ||
                upper>d::hugeint_t(std::numeric_limits<int64_t>::max()))return false;
        } else if(physical!=d::PhysicalType::INT32 && physical!=d::PhysicalType::INT64 &&
            physical!=d::PhysicalType::INT128)return false;
        // Decimal export/finalize retains its declared result range too.
        const auto &result=facts.expression.type;
        if(result.id()==d::LogicalTypeId::DECIMAL) {
            const auto limit=d::Hugeint::POWERS_OF_TEN[d::DecimalType::GetWidth(result)];
            if(lower<=-limit || upper>=limit)return false;
        }
        return true;
    }
    NativeCountRole count_role() const { return fields_.get<8>(); }
    bool builtin_sum() const { return fields_.get<9>(); }
    bool last_ignore_nulls() const { return fields_.get<11>(); }
    bool regression_count() const { return fields_.get<12>(); }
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
        return native && regression_count() == native->regression_count() &&
            last_ignore_nulls() == native->last_ignore_nulls() && builtin_sum() == native->builtin_sum() && raw_sum_type() == native->raw_sum_type() &&
            fields_.get<8>() == native->fields_.get<8>() && fields_.get<1>().get() == native->fields_.get<1>().get() && fields_.get<2>().get() == native->fields_.get<2>().get() && fields_.get<3>() == native->fields_.get<3>() &&
            bool(default_result()) == bool(native->default_result()) && (!default_result() || default_result()->fast_equals(*native->default_result())) && same_facts(fields_.get<5>().get(), native->fields_.get<5>().get()) &&
            fields_.get<0>() == native->fields_.get<0>() && fields_.get<6>().get().build == native->fields_.get<6>().get().build && fields_.get<6>().get().version == native->fields_.get<6>().get().version &&
            fields_.get<6>().get().same_dialect(native->fields_.get<6>().get()) && fields_.get<6>().get().payload == native->fields_.get<6>().get().payload &&
            fields_.get<7>().get().payload == native->fields_.get<7>().get().payload;
    }
    size_t hash_code() const override { return std::hash<std::string>{}(fields_.get<6>().get().payload) ^ std::hash<std::string>{}(fields_.get<7>().get().payload) ^ std::hash<int>{}(static_cast<int>(fields_.get<8>())); }
    std::optional<TextExtremum> keyed_extremum() const {
        if (!keyed_order.contains(fields_.get<6>().get().sql_dialect)) return {};
        return text_extremum(name(), argument_types());
    }
    std::optional<NativeScalarSelection> statistic_selection() const {
        if (const auto extremum = keyed_extremum())
            return binding_detail::describe_catalog(*extremum, 1,
                fields_.get<6>().get().sql_dialect, text_extrema, text_providers,
                udf::Domain::Standard, NativeScalarKernel::Aggregate);
        const auto &kind = fields_.get<13>();
        if (!kind) return {};
        return binding_detail::describe_catalog(*kind, argument_types().size(), fields_.get<6>().get().sql_dialect,
            stats_logical, stats_physical, fields_.get<14>(), NativeScalarKernel::Aggregate);
    }
    d::unique_ptr<d::BoundAggregateExpression> restore(d::Connection &connection, bool state) const {
        const auto &kind = fields_.get<13>();
        if (kind && name() != statistic_provider(*kind, argument_types().size(),
                binding_detail::udf_facts(connection, fields_.get<14>())))
            throw std::invalid_argument("Native aggregate binding environment changed; rebind aggregate");
        auto rebound = raw_sum_type() ? bind_sum_template(connection, argument_types(), raw_sum_type()) :
            bind_template(connection, fields_.get<0>(), fields_.get<1>().get(), last_ignore_nulls());
        require_count_kernel(*rebound, fields_.get<8>());
        if (builtin_sum()) {
            const auto expected = bind_sum_template(connection, argument_types(), raw_sum_type());
            if (!same_sum_kernel(*rebound, *expected))
                throw std::invalid_argument("Native Sum binding no longer matches the fixed intrinsic");
        }
        const auto rebound_facts = native_aggregate_properties(*rebound);
        const auto current = snapshot_native_expression(connection, *rebound);
        if (!same_facts(fields_.get<5>().get(), rebound_facts) || current.payload != fields_.get<6>().get().payload ||
            current.build != fields_.get<6>().get().build || !current.same_dialect(fields_.get<6>().get()))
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
                !current_snapshot.same_dialect(expected_snapshot))
                throw std::invalid_argument("Native raw Sum state definition changed; rebind");
            return expression;
        }
        return restore_snapshot(connection, state ? state_snapshot() : function_snapshot());
    }
    auto restore_pair(d::Connection &connection) const {
        // The call authenticates this immutable definition for this pair only.
        // Raw Sum consumes a freshly bound intrinsic to export its state.
        auto call = restore(connection, false);
        auto state = raw_sum_type() ? restore(connection, true) : restore_snapshot(connection, state_snapshot());
        return std::make_pair(std::move(call), std::move(state));
    }
private:
    static d::unique_ptr<d::BoundAggregateExpression> restore_snapshot(
            d::Connection &connection, const NativeExpressionSnapshot &snapshot) {
        auto expression = restore_native_expression(connection, snapshot);
        if (expression->GetExpressionClass() != d::ExpressionClass::BOUND_AGGREGATE)
            throw std::invalid_argument("Restored native aggregate definition is not an aggregate root");
        return d::unique_ptr_cast<d::Expression, d::BoundAggregateExpression>(std::move(expression));
    }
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
    identity_number(out, static_cast<int64_t>(snapshot.sql_dialect));
    identity_number(out,snapshot.dialect_compatibility_mode);identity_properties(out,snapshot.properties);
    identity_field(out,identity_hex(snapshot.payload));
}
std::string definition_identity(const Definition &definition) {
    std::string out="native-aggregate-state-identity:2:";
    identity_snapshot(out,definition.function_snapshot());identity_snapshot(out,definition.state_snapshot());
    identity_field(out,identity_hex(definition.name()));identity_number(out,int64_t(definition.count_role()));
    // A logical role can share both kernels and the exported state layout,
    // e.g. REGR_COUNT and a filtered two-input COUNT.
    identity_number(out, definition.regression_count());
    identity_number(out, definition.last_ignore_nulls());
    identity_number(out, definition.builtin_sum());
    const auto raw = definition.raw_sum_type();
    identity_number(out, raw.has_value());
    if (raw) identity_native(out, *raw);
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
enum class ResultPolicy { PreserveArgument, PreserveFirstOfTwo, Count, BoundType, CollectCollection, NdvRegisters };
c::PlanningBorrow<const c::NativeAggregateFunction> bind_function(d::Connection &connection, c::Expression::Children children,
    const std::string &name, ResultPolicy policy, bool discover_default = false, bool last_ignore_nulls = false,
    bool regression_count = false, std::optional<Statistic> statistic = {},
    udf::Domain statistic_domain = udf::Domain::Standard) {
    auto access = execution::CurrentAccess::get();
    std::vector<c::AnnotatedType> arguments;
    std::vector<d::LogicalType> input_types;
    for (const auto &child : children) {
        if (!child || !child->resolved()) throw std::invalid_argument("Native aggregate binding requires resolved arguments");
        arguments.emplace_back(child->data_type(), child->type_annotations()); input_types.push_back(child->data_type());
    }
    auto expression = bind_template(connection, name, arguments, last_ignore_nulls);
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
    if (policy == ResultPolicy::CollectCollection) {
        if (arguments.size() != 1 || facts.expression.type.id() != d::LogicalTypeId::LIST)
            throw std::invalid_argument("native collection result is not its input collection type");
        auto element = arguments[0].native_type;
        if (d::ExpressionBinder::ContainsNullType(element)) element = d::ExpressionBinder::ExchangeNullType(element);
        if (!d::ListType::GetChildType(facts.expression.type).EqualsIncludingCollation(element))
            throw std::invalid_argument("native collection changed a value-carrying input type");
        annotations = c::TypeAnnotations::collection(facts.expression.type, false,
            c::merge_common_type_annotations(element, {arguments[0]}));
    }
    const c::AnnotatedType result_type(policy == ResultPolicy::NdvRegisters
        ? d::LogicalType::VARCHAR : facts.expression.type, annotations);
    c::PlanningBorrow<const c::Literal> default_result;
    if (policy == ResultPolicy::Count || policy == ResultPolicy::CollectCollection || discover_default) {
        auto empty_value = evaluate_native_empty_aggregate(connection,*expression,input_types);
        if (policy == ResultPolicy::Count && empty_value.IsNull())
            throw std::invalid_argument("Native Count empty-input result unexpectedly NULL");
        if (policy == ResultPolicy::CollectCollection && (empty_value.IsNull() ||
                !empty_value.type().EqualsIncludingCollation(facts.expression.type) ||
                !d::ListValue::GetChildren(empty_value).empty()))
            throw std::invalid_argument("native collection empty-input result is not an empty list");
        if (!empty_value.IsNull())
            default_result = c::NodeFactory<c::Literal>::make(access,std::move(empty_value),annotations);
    }
    auto snapshot = snapshot_native_expression(connection, *expression);
    auto state = export_native_aggregate_state(connection, std::move(expression));
    auto state_snapshot = snapshot_native_expression(connection, *state);
    auto definition = c::NodeFactory<Definition>::make(access, name, std::move(arguments), result_type,
        policy != ResultPolicy::Count && policy != ResultPolicy::CollectCollection,
        std::move(default_result), facts, std::move(snapshot), std::move(state_snapshot), count_role, builtin_sum,
        std::optional<d::LogicalType>{}, last_ignore_nulls, regression_count, statistic, statistic_domain);
    return c::NodeFactory<c::NativeAggregateFunction>::make(access, std::move(children), std::move(definition));
}
}
aggregate_detail::RestoredAggregate aggregate_detail::restore_for_qualification(
        d::Connection &connection, const c::NativeAggregateFunction &function) {
    if (!function.binding_matches_input()) throw std::invalid_argument("Native aggregate arguments require rebinding");
    auto access = execution::CurrentAccess::get();
    const auto definition = access.cast<const Definition>(function.definition());
    if (!definition) throw std::invalid_argument("Unported native aggregate definition provider");
    // Issue identity from the same private provider only after both snapshots pass.
    auto [call, state] = definition->restore_pair(connection);
    return {std::move(call), std::move(state), definition_identity(*definition)};
}
aggregate_detail::AggregateInspection aggregate_detail::inspect_definition(
        d::Connection &connection, const c::NativeAggregateFunction &function) {
    auto access = execution::CurrentAccess::get();
    if(!function.binding_matches_input())throw std::invalid_argument("Native aggregate state arguments require rebinding");
    const auto definition=access.cast<const Definition>(function.definition());
    if(!definition)throw std::invalid_argument("Unported native aggregate state definition provider");
    // The private semantic owner authenticates both snapshots and environment.
    // A caller-supplied virtual metadata interface cannot mint this identity.
    auto restored = definition->restore_pair(connection);
    return {definition_identity(*definition), bool(restored.first->GetFilter())};
}
std::string native_aggregate_definition_identity(d::Connection &connection,const c::NativeAggregateFunction &function) {
    return aggregate_detail::inspect_definition(connection, function).identity;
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
bool native_tuple_count(const c::AggregateFunction &function) {
    const auto *native=dynamic_cast<const c::NativeAggregateFunction *>(&function);
    if(!native || !native->binding_matches_input() || native->children().size()<2)return false;
    const auto definition=c::CurrentAccess::get().cast<const Definition>(native->definition());
    return definition && definition->name()=="count" && definition->count_role()==NativeCountRole::Star;
}
bool native_regression_count(const c::NativeAggregateFunction &function) {
    const auto definition = c::CurrentAccess::get().cast<const Definition>(function.definition());
    return definition && definition->regression_count();
}
bool native_regression_combinable(d::Connection &connection,const c::AggregateFunction &function) {
    const auto *native=dynamic_cast<const c::NativeAggregateFunction *>(&function);
    if(!native || !native->binding_matches_input() || native->children().size()!=2)return false;
    const auto definition=c::CurrentAccess::get().cast<const Definition>(native->definition());
    if(!definition || !native_regression_aggregate(definition->name()))return false;
    // Restoration rebinds the exact pinned regression callable, not a name
    // lookup. Source linearRegression.scala merges these partial states even
    // though floating accumulation need not be bitwise order-independent.
    const auto actual=definition->restore(connection,false);
    (void)definition->restore(connection,true);
    return !actual->GetFilter() && !actual->IsDistinct() && !actual->GetOrderBys() &&
        actual->Function().HasStateCombineCallback() && actual->Function().HasGetStateTypeCallback();
}
bool native_statistical_combinable(d::Connection &connection,const c::AggregateFunction &function) {
    if(native_regression_combinable(connection,function))return true;
    const auto *native=dynamic_cast<const c::NativeAggregateFunction *>(&function);
    if(!native || !native->binding_matches_input())return false;
    const auto definition=c::CurrentAccess::get().cast<const Definition>(native->definition());
    if(!definition)return false;
    const auto &name=definition->name();
    const bool pair=name=="covar_pop" || name=="covar_samp" || name=="covar_samp_nan" || name=="corr" || name=="corr_null";
    const bool single=name=="sum" || name=="avg" || name=="stddev_pop" || name=="stddev_samp" ||
        name=="var_pop" || name=="var_samp" || name=="var_samp_nan" || name=="stddev_samp_nan" || name=="kurtosis_pop" || name=="kurtosis_pop_nan" || name=="skewness_pop" || name=="skewness_pop_nan" || name=="product";
    if((!pair && !single) || native->children().size()!=(pair?size_t(2):size_t(1)))return false;
    for(const auto &argument:definition->argument_types())if(!argument.native_type.IsNumeric())return false;
    // Source Sum/Average/Product/CentralMomentAgg/Covariance/PearsonCorrelation all
    // merge partial states. Preserve native floating order metadata and prove
    // the actual fixed implementation, including decimal scale/casts/bind data.
    const auto actual=definition->restore(connection,false);
    const auto expected=bind_statistical_template(connection,name,definition->argument_types(),definition->raw_sum_type());
    if(!same_sum_kernel(*actual,*expected))return false;
    (void)definition->restore(connection,true);
    return actual->Function().HasStateCombineCallback() && actual->Function().HasGetStateTypeCallback();
}
bool native_source_combinable_aggregate(d::Connection &connection,const c::AggregateFunction &function) {
    if(native_statistical_combinable(connection,function))return true;
    const auto *native=dynamic_cast<const c::NativeAggregateFunction *>(&function);
    if(!native || !native->binding_matches_input())return false;
    const auto definition=c::CurrentAccess::get().cast<const Definition>(native->definition());
    if(!definition)return false;
    // DuckDB 2.0.0 merges HLL registers by maximum. Keep the original
    // order metadata and qualify only the tested BIGINT state contract.
    if (definition->name() == "approx_count_distinct") {
        const auto &args = definition->argument_types();
        if (native->children().size() != 1 || args.size() != 1 || args[0].annotations ||
            !args[0].native_type.EqualsIncludingCollation(d::LogicalType::BIGINT)) return false;
        const auto actual = definition->restore(connection, false);
        const auto expected = bind_template(connection, definition->name(), args);
        if (!same_sum_kernel(*actual, *expected)) return false;
        const auto &kernel = actual->Function();
        (void)definition->restore(connection, true);
        return kernel.HasStateCombineCallback() && kernel.HasGetStateTypeCallback() &&
            kernel.HasExportAggregateStateCallback() && kernel.HasImportAggregateStateCallback();
    }
    if (definition->name() == "collect_list" || definition->name() == "collect_set") {
        if (native->children().size() != 1) return false;
        // Authenticate the fixed non-NULL list kernel and its typed native
        // state, rather than treating an order-dependent UDAF as combinable.
        const auto actual = definition->restore(connection, false);
        const auto expected = bind_template(connection, definition->name(), definition->argument_types());
        if (!same_sum_kernel(*actual, *expected)) return false;
        (void)definition->restore(connection, true);
        return !actual->GetFilter() && !actual->IsDistinct() && !actual->GetOrderBys() &&
            actual->Function().HasStateCombineCallback() && actual->Function().HasGetStateTypeCallback();
    }
    const bool extremum = native_extremum_by_aggregate(definition->name());
    if(native->children().size() != (extremum ? size_t(2) : size_t(1)))return false;
    // Keyed MIN/MAX are logically unary. The two physical arguments
    // share one input, so a volatile expression would need prior projection.
    const auto keyed = definition->keyed_extremum();
    if (keyed && !native->children()[0]->deterministic()) return false;
    const bool first = native_first_ignore_nulls(connection,function).has_value();
    const bool last = native_last_ignore_nulls(connection,function).has_value();
    if(!first && !last && !extremum && !keyed && !native_bitwise_aggregate(definition->name()))return false;
    // Spark First.merge keeps an already-set left value, including NULL when
    // respected. Native First/AnyValue preserve that same two-level state;
    // AnyValue leaves it unset for ignored NULL rows. Authenticate the fixed
    // factory and exported state without claiming order invariance or admitting
    // a same-name UDAF. Last prefers a set right state; its native skip-NULL
    // variant leaves ignored NULL rows unset without evaluating a copied FILTER.
    // MinBy/MaxBy retain the winning value and ordering in
    // the native state, including a NULL value. Ties follow native selection,
    // as in the existing MinBy adapter. Integral bit states share this gate.
    const auto actual=definition->restore(connection,false);
    (void)definition->restore(connection,true);
    return (!keyed || actual->GetChildren().size() == 2) &&
        !actual->GetFilter() && !actual->IsDistinct() && !actual->GetOrderBys() &&
        actual->Function().HasStateCombineCallback() && actual->Function().HasGetStateTypeCallback();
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
std::optional<bool> native_last_ignore_nulls(d::Connection &connection,const c::AggregateFunction &function) {
    const auto *native=dynamic_cast<const c::NativeAggregateFunction *>(&function);
    if(!native || !native->binding_matches_input() || native->children().size()!=1)return {};
    const auto definition=c::CurrentAccess::get().cast<const Definition>(native->definition());
    if(!definition || definition->name()!="last")return {};
    const bool ignore=definition->last_ignore_nulls();
    const auto actual=definition->restore(connection,false);
    const auto expected=bind_template(connection,"last",definition->argument_types(),ignore);
    const bool qualified=same_sum_kernel(*actual,*expected) && actual->Equals(*expected);
    return qualified?std::optional<bool>(ignore):std::nullopt;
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
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_max_by(duckdb::Connection &connection,
    catalyst::Expression::Ptr value, catalyst::Expression::Ptr ordering) {
    return bind_function(connection,{std::move(value),std::move(ordering)},"arg_max_null",ResultPolicy::PreserveFirstOfTwo);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_max(duckdb::Connection &connection, catalyst::Expression::Ptr child) {
    return bind_function(connection, {std::move(child)}, "max", ResultPolicy::PreserveArgument);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_first(duckdb::Connection &connection, catalyst::Expression::Ptr child, bool ignore_nulls) {
    return bind_function(connection, {std::move(child)}, ignore_nulls ? "any_value" : "first", ResultPolicy::PreserveArgument);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_last(duckdb::Connection &connection, catalyst::Expression::Ptr child, bool ignore_nulls) {
    // The native aggregate definition records the policy and state layout.
    // Both grouped state updates and Window LastValue evaluate the value once;
    // state merge and the bound NULL policy are authenticated by the native owner.
    return bind_function(connection,{std::move(child)},"last",ResultPolicy::PreserveArgument,false,ignore_nulls);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_count(duckdb::Connection &connection, catalyst::Expression::Ptr child) {
    return bind_function(connection, {std::move(child)}, "count", ResultPolicy::Count);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_collect_list(duckdb::Connection &connection, catalyst::Expression::Ptr child) {
    return bind_function(connection, {std::move(child)}, "collect_list", ResultPolicy::CollectCollection);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_collect_set(duckdb::Connection &connection, catalyst::Expression::Ptr child) {
    return bind_function(connection, {std::move(child)}, "collect_set", ResultPolicy::CollectCollection);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_count_if(duckdb::Connection &connection, catalyst::Expression::Ptr predicate) {
    if (!predicate || !predicate->resolved() ||
        !predicate->data_type().EqualsIncludingCollation(d::LogicalType::BOOLEAN) || predicate->type_annotations())
        throw std::invalid_argument("native CountIf requires one prepared Boolean predicate");
    auto access = execution::CurrentAccess::get();
    // Fixed Spark CountIf replaces itself with Count(NullIf(predicate,false)).
    // For prepared BOOLEAN, TRUE-or-NULL has exactly the same counted values.
    // Keep one predicate occurrence even when it is volatile or fallible.
    auto counted = c::NodeFactory<c::If>::make(access, std::move(predicate),
        c::NodeFactory<c::Literal>::make(access, d::Value::BOOLEAN(true)),
        c::NodeFactory<c::Literal>::make(access, d::Value(d::LogicalType::BOOLEAN)));
    return bind_native_count(connection, std::move(counted));
}
catalyst::LogicalPlan::Ptr build_native_ndv_aggregate(duckdb::Connection &connection,
                                                       catalyst::LogicalPlan::Ptr input, size_t ordinal, bool export_registers) {
    auto access = c::CurrentAccess::get();
    auto key = input->output().at(ordinal);
    auto ndv = export_registers
        ? bind_function(connection, {key}, "approx_count_distinct", ResultPolicy::NdvRegisters)
        : bind_native_catalyst_aggregate(connection, "approx_count_distinct", {key});
    auto count = bind_native_catalyst_aggregate(connection, "count", {key});
    return c::NodeFactory<c::Aggregate>::make(access, c::LogicalPlan::Expressions{}, c::Aggregate::AggregateList{
        c::NodeFactory<c::Alias>::make(access, ndv->to_aggregate_expression(), "ndv"),
        c::NodeFactory<c::Alias>::make(access, count->to_aggregate_expression(), "non_null"),
        c::NodeFactory<c::Alias>::make(access, bind_native_count_star(connection)->to_aggregate_expression(), "n")}, input);
}

catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_count_star(duckdb::Connection &connection) {
    return bind_function(connection, {}, "count_star", ResultPolicy::Count);
}
namespace {
c::PlanningBorrow<const c::NativeAggregateFunction> bind_statistic(d::Connection &connection,
        c::Expression::Children children, Statistic kind, std::optional<bool> null_on_undefined,
        bool discover_default = false) {
    const auto domain = !null_on_undefined ? udf::Domain::Standard :
        *null_on_undefined ? udf::Domain::NullOnUndefined : udf::Domain::NativeOnUndefined;
    const auto name = statistic_provider(kind, children.size(), binding_detail::udf_facts(connection, domain));
    return bind_function(connection, std::move(children), name, ResultPolicy::BoundType,
        discover_default, false, false, kind, domain);
}
} // namespace
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_catalyst_aggregate(
        duckdb::Connection &connection, const std::string &name, catalyst::Expression::Children children) {
    if (name == "covar_samp" || name == "corr") {
        if (children.size() < 2 || children.size() > 3)
            throw std::invalid_argument("native paired statistic requires two values and optional Boolean literal singleton policy");
        std::optional<bool> null_on_singleton;
        if (children.size() == 3) {
            const auto literal = c::CurrentAccess::get().cast<const c::Literal>(children[2]);
            if (!literal || literal->data_type() != d::LogicalType::BOOLEAN || literal->value().IsNull())
                throw std::invalid_argument("native paired statistic singleton policy requires a non-NULL Boolean literal");
            null_on_singleton = literal->value().GetValue<bool>();
        }
        return name == "covar_samp" ?
            bind_native_covar_samp(connection, children[0], children[1], null_on_singleton.value_or(true)) :
            bind_native_corr(connection, children[0], children[1], null_on_singleton);
    }
    if (name == "var_samp" || name == "variance" || name == "stddev_samp" || name == "stddev") {
        if (children.empty() || children.size() > 2)
            throw std::invalid_argument("native sample statistic requires a value and optional Boolean literal singleton policy");
        bool null_on_singleton = true;
        if (children.size() == 2) {
            const auto literal = c::CurrentAccess::get().cast<const c::Literal>(children[1]);
            if (!literal || literal->data_type() != d::LogicalType::BOOLEAN || literal->value().IsNull())
                throw std::invalid_argument("native sample statistic singleton policy requires a non-NULL Boolean literal");
            null_on_singleton = literal->value().GetValue<bool>();
        }
        return name == "var_samp" || name == "variance" ?
            bind_native_var_samp(connection, children[0], null_on_singleton) :
            bind_native_stddev_samp(connection, children[0], null_on_singleton);
    }
    if (name == "kurtosis") {
        if (children.empty() || children.size() > 2)
            throw std::invalid_argument("native Kurtosis requires a value and optional Boolean literal zero-variance policy");
        bool null_on_zero = true;
        if (children.size() == 2) {
            const auto literal = c::CurrentAccess::get().cast<const c::Literal>(children[1]);
            if (!literal || literal->data_type() != d::LogicalType::BOOLEAN || literal->value().IsNull())
                throw std::invalid_argument("native Kurtosis zero-variance policy requires a non-NULL Boolean literal");
            null_on_zero = literal->value().GetValue<bool>();
        }
        return bind_native_kurtosis(connection, children[0], null_on_zero);
    }
    if (name == "skewness") {
        if (children.empty() || children.size() > 2)
            throw std::invalid_argument("native Skewness requires a value and optional Boolean literal zero-variance policy");
        bool null_on_zero = true;
        if (children.size() == 2) {
            const auto literal = c::CurrentAccess::get().cast<const c::Literal>(children[1]);
            if (!literal || literal->data_type() != d::LogicalType::BOOLEAN || literal->value().IsNull())
                throw std::invalid_argument("native Skewness zero-variance policy requires a non-NULL Boolean literal");
            null_on_zero = literal->value().GetValue<bool>();
        }
        return bind_native_skewness(connection, children[0], null_on_zero);
    }
    if (name == "collect_list") {
        if (children.size() != 1) throw std::invalid_argument("native CollectList requires exactly one value");
        return bind_native_collect_list(connection, std::move(children[0]));
    }
    if (name == "collect_set") {
        if (children.size() != 1) throw std::invalid_argument("native CollectSet requires exactly one value");
        return bind_native_collect_set(connection, std::move(children[0]));
    }
    if (name == "count_if") {
        if (children.size() != 1) throw std::invalid_argument("native CountIf requires exactly one predicate");
        return bind_native_count_if(connection, std::move(children[0]));
    }
    if (name == "regr_count") {
        // Fixed Spark linearRegression.scala: RegrCount.replacement is
        // Count(Seq(y,x)), not the native 32-bit REGR_COUNT result kernel.
        if(children.size()!=2)throw std::invalid_argument("native RegrCount requires its numeric (y, x) pair");
        for(const auto &child:children)
            if(!child || !child->resolved() || !child->data_type().IsNumeric())
                throw std::invalid_argument("native RegrCount requires prepared numeric operands");
        return bind_function(connection, std::move(children), "count", ResultPolicy::Count,
            false, false, true);
    }
    if (name == "min_by" || name == "max_by") {
        if(children.size()!=2)throw std::invalid_argument("native MinBy/MaxBy requires a value and ordering");
        return name=="min_by" ? bind_native_min_by(connection,children[0],children[1]) :
            bind_native_max_by(connection,children[0],children[1]);
    }
    if (name == "first") {
        if(children.empty() || children.size()>2)throw std::invalid_argument("native First requires a value and optional Boolean literal NULL policy");
        bool ignore=false;
        if(children.size()==2) {
            const auto literal=c::CurrentAccess::get().cast<const c::Literal>(children[1]);
            if(!literal || literal->data_type()!=d::LogicalType::BOOLEAN || literal->value().IsNull())
                throw std::invalid_argument("native First NULL policy requires a non-NULL Boolean literal");
            ignore=literal->value().GetValue<bool>();
        }
        return bind_native_first(connection,children[0],ignore);
    }
    if (name == "last") {
        if(children.empty() || children.size()>2)throw std::invalid_argument("native Last requires a value and optional Boolean literal NULL policy");
        bool ignore=false;
        if(children.size()==2) {
            const auto literal=c::CurrentAccess::get().cast<const c::Literal>(children[1]);
            // Spark FirstLast.validateIgnoreNullExpr accepts a Boolean literal,
            // not a row expression or an arbitrary foldable control.
            if(!literal || literal->data_type()!=d::LogicalType::BOOLEAN || literal->value().IsNull())
                throw std::invalid_argument("native Last NULL policy requires a non-NULL Boolean literal");
            ignore=literal->value().GetValue<bool>();
        }
        return bind_native_last(connection,children[0],ignore);
    }
    if (name == "count") {
        if (children.empty()) throw std::invalid_argument("Native Count requires at least one argument");
        return bind_function(connection,std::move(children),name,ResultPolicy::Count);
    }
    if (name == "count_star") {
        if (!children.empty()) throw std::invalid_argument("Native CountStar cannot have arguments");
        return bind_native_count_star(connection);
    }
    // Existing aggregate descriptors can already encode the policy in
    // their spelling. Keep their fixed arity and empty-input discovery.
    if (name == "skewness_pop" || name == "skewness_pop_nan")
        return bind_statistic(connection, std::move(children), Statistic::Skewness, name == "skewness_pop", true);
    if (name == "kurtosis_pop" || name == "kurtosis_pop_nan")
        return bind_statistic(connection, std::move(children), Statistic::Kurtosis, name == "kurtosis_pop", true);
    if (name == "var_samp_nan")
        return bind_statistic(connection, std::move(children), Statistic::VarSamp, false, true);
    if (name == "stddev_samp_nan")
        return bind_statistic(connection, std::move(children), Statistic::StddevSamp, false, true);
    if (name == "covar_samp_nan")
        return bind_statistic(connection, std::move(children), Statistic::CovarSamp, false, true);
    if (name == "corr_null")
        return bind_statistic(connection, std::move(children), Statistic::Corr, true, true);
    // PG already authenticates its builtin instruction. The native owner binds,
    // snapshots and revalidates the actual definition, including state export.
    // Do not infer support merely from the instruction name.
    return bind_function(connection,std::move(children),name,
        native_extremum_by_aggregate(name) ? ResultPolicy::PreserveFirstOfTwo :
            name == "min" || name == "max" || native_bitwise_aggregate(name) ?
            ResultPolicy::PreserveArgument : ResultPolicy::BoundType,true);
}
std::optional<NativeScalarSelection> aggregate_detail::statistic_selection(const catalyst::NativeAggregateFunction &function) {
    const auto definition = c::CurrentAccess::get().cast<const Definition>(function.definition());
    return definition ? definition->statistic_selection() : std::nullopt;
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_skewness(duckdb::Connection &connection, catalyst::Expression::Ptr child, bool null_on_divide_by_zero) {
    // Spark Skewness is the uncorrected population third moment. Capture the
    // bound zero-variance policy in the actual native function/state identity.
    return bind_statistic(connection, {std::move(child)}, Statistic::Skewness, null_on_divide_by_zero);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_covar_samp(duckdb::Connection &connection, catalyst::Expression::Ptr left, catalyst::Expression::Ptr right, bool null_on_divide_by_zero) {
    return bind_statistic(connection, {std::move(left), std::move(right)}, Statistic::CovarSamp, null_on_divide_by_zero);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_corr(duckdb::Connection &connection, catalyst::Expression::Ptr left,
        catalyst::Expression::Ptr right, std::optional<bool> null_on_divide_by_zero) {
    return bind_statistic(connection, {std::move(left), std::move(right)}, Statistic::Corr, null_on_divide_by_zero);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_var_samp(duckdb::Connection &connection, catalyst::Expression::Ptr child, bool null_on_divide_by_zero) {
    return bind_statistic(connection, {std::move(child)}, Statistic::VarSamp, null_on_divide_by_zero);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_stddev_samp(duckdb::Connection &connection, catalyst::Expression::Ptr child, bool null_on_divide_by_zero) {
    return bind_statistic(connection, {std::move(child)}, Statistic::StddevSamp, null_on_divide_by_zero);
}
catalyst::PlanningBorrow<const catalyst::NativeAggregateFunction> bind_native_kurtosis(duckdb::Connection &connection, catalyst::Expression::Ptr child, bool null_on_divide_by_zero) {
    // Fixed Spark Kurtosis evaluates n*M4/(M2*M2)-3: use the native
    // population kernel, not DuckDB's bias-corrected sample kurtosis.
    return bind_statistic(connection, {std::move(child)}, Statistic::Kurtosis, null_on_divide_by_zero);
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
    const auto aggregate_outputs = aggregate->aggregate_expressions();
    if (aggregate->grouping_expressions().empty() &&
            std::none_of(aggregate_outputs.begin(), aggregate_outputs.end(),
                [](const auto &result) { return c::AggregateExpression::contains_aggregate(*result); })) {
        // DuckDB 2.0.0 RemoveUnusedColumns retains COUNT(*) when a global
        // aggregate loses all functions. Do the same after Catalyst column
        // pruning, before AggUtils constructs the actual Partial/Final pair.
        // The strategy restores the original public output with a Project;
        // native COUNT owns initialization, state transport and finalization.
        auto outputs = aggregate_outputs;
        outputs.push_back(c::NodeFactory<c::Alias>::make(access,
            bind_native_count_star(connection)->to_aggregate_expression(), "_native_global_row_count"));
        auto prepared = c::NodeFactory<c::Aggregate>::make(access, c::Expression::Children{},
            std::move(outputs), aggregate->child(), aggregate->hint());
        prepared->copy_tags_from(*aggregate);
        return prepared;
    }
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
        c::Expression::Ptr key;
        if (native_dialect_transforms_key(*connection.context, group->data_type(), ComparisonKeyUse::Hash)) {
            // Carry the same binary domain as Join through Partial, Hash
            // Exchange and Final. Only First below consumes the original value.
            key = bind_native_collation_key(connection, c::NodeFactory<c::CollationKey>::make(access, group));
        } else {
            const auto callable = bind_native_grouping_callable(connection,c::AnnotatedType(group->data_type(),group->type_annotations()));
            if (!callable) { groups.push_back(group); continue; }
            key = c::NodeFactory<c::ApplyFunctionExpression>::make(access, *callable,c::Expression::Children{group});
        }
        c::Expression::Ptr representative = bind_native_first(connection,group,false)->to_aggregate_expression();
        // A keyed group is nonempty. First's general empty-global contract
        // remains nullable; only this group-reference result inherits its input.
        if (!group->nullable()) representative = c::NodeFactory<c::KnownNotNull>::make(access, representative);
        replacements.push_back({group,key,representative}); groups.push_back(key);
    }
    const bool prepare_counts = native_dialect_transforms_key(*connection.context, d::LogicalType::VARCHAR, ComparisonKeyUse::Hash);
    if (replacements.empty() && !prepare_counts) return aggregate;
    bool changed = !replacements.empty();
    std::function<c::Expression::Ptr(const c::Expression::Ptr &)> rewrite;
    rewrite = [&](const c::Expression::Ptr &node) -> c::Expression::Ptr {
        // Native BaseSelectBinder::TryBindGroup does not bind group references
        // while inside an existing aggregate (including its FILTER arguments).
        if (const auto call = access.cast<const c::AggregateExpression>(node)) {
            if (!prepare_counts || !call->is_distinct() || call->mode() != c::AggregateMode::Complete ||
                    call->filter() || native_count_role(*call->aggregate_function()) != NativeCountRole::Arguments)
                return node;
            const auto input = access.cast<const c::AttributeReference>(call->aggregate_function()->children()[0]);
            if (!input || !native_dialect_transforms_key(*connection.context, input->data_type(), ComparisonKeyUse::Hash)) return node;

            // COUNT consumes only the nullness of its deduplicated input.
            // Bind it to the same NULL-preserving key AggUtils will project,
            // shuffle and deduplicate. Never replace the input of a sibling
            // value aggregate, or reinterpret a stale COUNT definition.
            const auto original = access.cast<const c::NativeAggregateFunction>(call->aggregate_function());
            (void)restore_native_aggregate_function(connection, *original);
            const auto key = bind_native_collation_key(connection, c::NodeFactory<c::CollationKey>::make(access, input));
            changed = true;
            return c::NodeFactory<c::AggregateExpression>::make(access, bind_native_count(connection, key),
                call->mode(), true, call->filter(), call->result_id());
        }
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
    if (!changed) return aggregate;
    auto prepared = c::NodeFactory<c::Aggregate>::make(access, std::move(groups), std::move(outputs),
        aggregate->child(), aggregate->hint());
    prepared->copy_tags_from(*aggregate);
    return prepared;
}
duckdb::unique_ptr<duckdb::BoundAggregateExpression> restore_native_aggregate_function(duckdb::Connection &connection,
    const catalyst::NativeAggregateFunction &function, bool state) {
    if (!function.binding_matches_input()) throw std::invalid_argument("Native aggregate arguments require rebinding");
    const auto *definition = dynamic_cast<const Definition *>(&*function.definition());
    if (!definition) throw std::invalid_argument("Unported native aggregate definition provider");
    if (definition->keyed_extremum() && !function.children()[0]->deterministic())
        throw std::invalid_argument("native keyed Min/Max requires a deterministic input slot");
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
