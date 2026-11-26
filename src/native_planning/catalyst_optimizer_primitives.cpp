/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include <duckdb/main/connection.hpp>
#include "lemo/native_planning/catalyst_optimizer_primitives.hpp"
#include "lemo/native_planning/planning_native_snapshot.hpp"
#include "lemo/native_planning/catalyst_expression.hpp"
#include "lemo/native_planning/catalyst_arithmetic.hpp"
#include "lemo/catalyst/optimizer/optimizer.hpp"
#include <duckdb/planner/expression/bound_reference_expression.hpp>
#include <duckdb/function/function_binder.hpp>
#include <duckdb/main/client_context.hpp>
#include <core_functions/scalar/generic_functions.hpp>
#include <json_functions.hpp>
#include <duckdb/planner/expression/bound_cast_expression.hpp>
#include <duckdb/planner/expression/bound_constant_expression.hpp>
namespace lemo {
namespace {
namespace c = catalyst;
namespace d = duckdb;
using DecimalPrimitive = c::NativeDecimalPrimitive;
bool same_snapshot(const NativeExpressionSnapshot &a, const NativeExpressionSnapshot &b) {
    return a.version == b.version && a.build == b.build && a.dialect_compatibility_mode == b.dialect_compatibility_mode &&
        a.payload == b.payload && a.properties.type.EqualsIncludingCollation(b.properties.type) &&
        a.properties.consistent == b.properties.consistent && a.properties.volatile_expression == b.properties.volatile_expression &&
        a.properties.can_throw == b.properties.can_throw && a.properties.foldable == b.properties.foldable;
}
d::unique_ptr<d::Expression> bind_decimal_intrinsic(d::Connection &connection, bool finalize,
        d::vector<d::unique_ptr<d::Expression>> inputs) {
    auto prototype = finalize ? d::LemoDecimalSumResultFun::GetFunction() : d::LemoUnscaledValueFun::GetFunction();
    prototype.SetName(finalize ? d::LemoDecimalSumResultFun::Name : d::LemoUnscaledValueFun::Name);
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        result = d::FunctionBinder(*connection.context).BindScalarFunction(prototype, std::move(inputs));
    });
    return result;
}
d::unique_ptr<d::Expression> unscaled_template(d::Connection &connection, const c::AnnotatedType &argument) {
    const auto &type = argument.native_type;
    if (type.HasAlias() || argument.annotations || type.id() != d::LogicalTypeId::DECIMAL ||
        d::DecimalType::GetWidth(type) > 18)
        throw c::UnsupportedOptimizerPath("native UnscaledValue requires a DECIMAL with at most 18 digits");
    d::vector<d::unique_ptr<d::Expression>> inputs;
    inputs.push_back(d::make_uniq<d::BoundReferenceExpression>(type, 0));
    return bind_decimal_intrinsic(connection, false, std::move(inputs));
}
d::unique_ptr<d::Expression> decimal_template(d::Connection &connection, const c::AnnotatedType &argument,
        int32_t precision, int32_t scale, bool null_on_overflow) {
    if (argument.annotations) throw c::UnsupportedOptimizerPath("native MakeDecimal does not accept annotated numeric input");
    if (argument.native_type == d::LogicalType::HUGEINT) {
        if (precision != 38 || null_on_overflow)
            throw c::UnsupportedOptimizerPath("HUGEINT MakeDecimal requires checked native SUM finalization");
        d::vector<d::unique_ptr<d::Expression>> inputs;
        inputs.push_back(d::make_uniq<d::BoundReferenceExpression>(argument.native_type, 0));
        inputs.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value::INTEGER(scale)));
        return bind_decimal_intrinsic(connection, true, std::move(inputs));
    }
    if (argument.native_type != d::LogicalType::BIGINT)
        throw c::UnsupportedOptimizerPath("native MakeDecimal requires BIGINT or qualified HUGEINT input");
    auto input = bind_native_cast(connection, d::make_uniq<d::BoundReferenceExpression>(argument.native_type, 0), d::LogicalType::DECIMAL(19, 0));
    const auto width = static_cast<uint8_t>(std::max(1, scale));
    // This is one compile-time constant, not extraction or construction of row values.
    d::Value factor;
    if (width <= 4) factor = d::Value::DECIMAL(int16_t(1), width, scale);
    else if (width <= 9) factor = d::Value::DECIMAL(int32_t(1), width, scale);
    else if (width <= 18) factor = d::Value::DECIMAL(int64_t(1), width, scale);
    else factor = d::Value::DECIMAL(d::hugeint_t(1), width, scale);
    d::vector<d::unique_ptr<d::Expression>> inputs;
    inputs.push_back(std::move(input));
    inputs.push_back(d::make_uniq<d::BoundConstantExpression>(std::move(factor)));
    return bind_native_cast(connection, bind_native_binary_intrinsic(connection, c::BinaryArithmeticKind::Multiply, std::move(inputs)),
        d::LogicalType::DECIMAL(precision, scale), null_on_overflow);
}
class DecimalDefinition final : public c::NativeDecimalDefinition {
    using Fields = c::PlanningFields<DecimalPrimitive, c::QualifiedNative<c::AnnotatedType>,
        c::QualifiedNative<c::AnnotatedType>, int32_t, int32_t, bool, c::QualifiedNative<NativeExpressionSnapshot>, bool>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<DecimalDefinition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, DecimalPrimitive kind, c::AnnotatedType argument,
            int32_t precision, int32_t scale, bool null_on_overflow, NativeExpressionSnapshot snapshot, bool null_intolerant) {
        c::AnnotatedType result(snapshot.properties.type);
        return {Fields(std::make_tuple(kind, c::qualify_native(std::move(argument)), c::qualify_native(std::move(result)),
            precision, scale, null_on_overflow, c::qualify_native(std::move(snapshot)), null_intolerant))};
    }
public:
    DecimalDefinition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeDecimalDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeDecimalDefinition::Trace(v); fields_.Trace(v); }
    std::vector<c::AnnotatedType> input_types() const override { return {argument()}; }
    const c::AnnotatedType &result_type() const override { return fields_.get<2>().get(); }
    const std::string &debug_name() const override { static const std::string unscaled("UnscaledValue"), decimal("MakeDecimal"); return kind() == DecimalPrimitive::UnscaledValue ? unscaled : decimal; }
    bool deterministic() const override { return snapshot().properties.consistent && !snapshot().properties.volatile_expression; }
    bool throwable() const override { return snapshot().properties.can_throw; }
    bool null_intolerant() const override { return fields_.get<7>(); }
    bool equals(const c::NativeScalarFunction &function) const override {
        const auto *other = dynamic_cast<const DecimalDefinition *>(&function);
        return other && kind() == other->kind() && argument() == other->argument() && precision() == other->precision() &&
            scale() == other->scale() && null_on_overflow() == other->null_on_overflow() &&
            null_intolerant() == other->null_intolerant() && same_snapshot(snapshot(), other->snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot().payload) ^ size_t(kind()); }
    DecimalPrimitive kind() const override { return fields_.get<0>(); }
    const c::AnnotatedType &argument() const { return fields_.get<1>().get(); }
    int32_t precision() const override { return fields_.get<3>(); }
    int32_t scale() const override { return fields_.get<4>(); }
    bool null_on_overflow() const override { return fields_.get<5>(); }
    const NativeExpressionSnapshot &snapshot() const { return fields_.get<6>().get(); }
    d::unique_ptr<d::Expression> restore(d::Connection &connection) const {
        auto current = kind() == DecimalPrimitive::UnscaledValue ? unscaled_template(connection, argument()) :
            decimal_template(connection, argument(), precision(), scale(), null_on_overflow());
        if (current->PropagatesNullValues() != null_intolerant() || !same_snapshot(snapshot(), snapshot_native_expression(connection, *current)))
            throw std::invalid_argument("native decimal primitive environment changed; rebind");
        // Metadata and bind state were just recreated and compared. Retain
        // these intrinsic callbacks rather than a same-name catalog overload.
        return current;
    }
private:
    const Fields fields_;
};
// DuckDB 2.0.0 TransformFunctionInternal changes document-wide numeric read
// flags if ANY output contains DECIMAL. MAP key conversion/validation and
// other conversion families remain outside this qualification.
// Restrict the whole original schema, including fields that may be removed.
// No catalog/UDT casts, aliases, collations or annotations issue this proof.
bool json_pruning_type(const d::LogicalType &type) {
    if (type.HasAlias()) return false;
    switch (type.id()) {
    case d::LogicalTypeId::BOOLEAN:
    case d::LogicalTypeId::TINYINT:
    case d::LogicalTypeId::SMALLINT:
    case d::LogicalTypeId::INTEGER:
    case d::LogicalTypeId::BIGINT:
    case d::LogicalTypeId::UTINYINT:
    case d::LogicalTypeId::USMALLINT:
    case d::LogicalTypeId::UINTEGER:
    case d::LogicalTypeId::UBIGINT:
    case d::LogicalTypeId::HUGEINT:
    case d::LogicalTypeId::UHUGEINT:
    case d::LogicalTypeId::FLOAT:
    case d::LogicalTypeId::DOUBLE:
        return true;
    case d::LogicalTypeId::VARCHAR:
        return type.EqualsIncludingCollation(d::LogicalType::VARCHAR);
    case d::LogicalTypeId::STRUCT:
        if (d::StructType::GetChildCount(type) == 0) return false;
        for (d::idx_t i = 0; i < d::StructType::GetChildCount(type); ++i)
            if (!json_pruning_type(d::StructType::GetChildType(type, i))) return false;
        return true;
    case d::LogicalTypeId::LIST:
        return json_pruning_type(d::ListType::GetChildType(type));
    default:
        return false;
    }
}
bool json_pruning_domain(const c::FormatExpression &expression) {
    const auto &type = expression.schema().native_type;
    const bool container = type.id() == d::LogicalTypeId::STRUCT ||
        (type.id() == d::LogicalTypeId::LIST && d::ListType::GetChildType(type).id() == d::LogicalTypeId::STRUCT);
    return expression.kind() == c::FormatExpressionKind::JsonToStructs && container &&
        expression.options().empty() && !expression.time_zone_id() && !expression.variant_allow_duplicate_keys() &&
        !expression.required_schema() && !expression.schema().annotations && !expression.child()->type_annotations() &&
        expression.child()->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR) && json_pruning_type(type);
}
// The fixed JSON writer/reader are inverses for these exact container types:
// integer and Boolean tokens are exact; VARCHAR is escaped/read with its length;
// STRUCT/LIST retain validity recursively. Other type families are unqualified.
bool json_round_trip_type(const d::LogicalType &type) {
    if (type.HasAlias()) return false;
    switch (type.id()) {
    case d::LogicalTypeId::BOOLEAN:
    case d::LogicalTypeId::TINYINT:
    case d::LogicalTypeId::SMALLINT:
    case d::LogicalTypeId::INTEGER:
    case d::LogicalTypeId::BIGINT:
    case d::LogicalTypeId::UTINYINT:
    case d::LogicalTypeId::USMALLINT:
    case d::LogicalTypeId::UINTEGER:
    case d::LogicalTypeId::UBIGINT:
    case d::LogicalTypeId::HUGEINT:
    case d::LogicalTypeId::UHUGEINT:
        return true;
    case d::LogicalTypeId::VARCHAR:
        return type.EqualsIncludingCollation(d::LogicalType::VARCHAR);
    case d::LogicalTypeId::STRUCT:
        if (d::StructType::GetChildCount(type) == 0) return false;
        for (d::idx_t i = 0; i < d::StructType::GetChildCount(type); ++i)
            if (!json_round_trip_type(d::StructType::GetChildType(type, i))) return false;
        return true;
    case d::LogicalTypeId::LIST:
        return json_round_trip_type(d::ListType::GetChildType(type));
    default:
        return false;
    }
}
bool json_round_trip_domain(const c::FormatExpression &expression) {
    const auto &type = expression.schema().native_type;
    if (expression.kind() == c::FormatExpressionKind::CsvToStructs ||
        (type.id() != d::LogicalTypeId::STRUCT && type.id() != d::LogicalTypeId::LIST) ||
        !expression.options().empty() || expression.time_zone_id() || expression.variant_allow_duplicate_keys() ||
        expression.required_schema() || expression.schema().annotations || expression.child()->type_annotations() ||
        !json_round_trip_type(type)) return false;
    return expression.kind() == c::FormatExpressionKind::StructsToJson ||
        expression.child()->data_type().EqualsIncludingCollation(d::LogicalType::VARCHAR);
}
d::unique_ptr<d::Expression> bind_json_intrinsic(d::Connection &connection, bool writer,
        d::vector<d::unique_ptr<d::Expression>> inputs) {
    d::unique_ptr<d::Expression> result;
    connection.context->RunFunctionInTransaction([&] {
        auto functions = writer ? d::JSONFunctions::GetToJSONFunction() : d::JSONFunctions::GetTransformFunction();
        d::vector<d::LogicalType> types;
        for (const auto &input : inputs) types.push_back(input->GetReturnType());
        auto builtin = *functions.GetFunctionByArguments(*connection.context, types);
        builtin.SetName(writer ? "to_json" : "json_transform");
        result = d::FunctionBinder(*connection.context).BindScalarFunction(builtin, std::move(inputs));
    });
    return result;
}
d::unique_ptr<d::Expression> format_template(d::Connection &connection, const c::FormatExpression &expression) {
    if (!expression.options().empty() || expression.time_zone_id() || expression.variant_allow_duplicate_keys())
        throw c::UnsupportedOptimizerPath("native JSON options, time zone and duplicate-key policies require a qualified extension");
    if (expression.kind() == c::FormatExpressionKind::CsvToStructs)
        throw c::UnsupportedOptimizerPath("CsvToStructs requires a native scalar CSV provider; read_csv is a table function");
    d::vector<d::unique_ptr<d::Expression>> inputs;
    inputs.push_back(d::make_uniq<d::BoundReferenceExpression>(expression.child()->data_type(), 0));
    if (expression.kind() == c::FormatExpressionKind::JsonToStructs) {
        const auto type = expression.result_type().native_type;
        const auto structure = c::AnyTreeNode::quote_json(type.ToString());
        inputs.push_back(d::make_uniq<d::BoundConstantExpression>(d::Value(structure)));
        return bind_json_intrinsic(connection, false, std::move(inputs));
    }
    auto result = bind_json_intrinsic(connection, true, std::move(inputs));
    return d::BoundCastExpression::AddDefaultCastToType(std::move(result), d::LogicalType::VARCHAR);
}
class FormatDefinition final : public c::NativeFormatDefinition {
    using Fields = c::PlanningFields<c::FormatExpressionKind, c::QualifiedNative<c::AnnotatedType>, c::FormatOptions,
        std::optional<std::string>, std::optional<c::QualifiedNative<c::AnnotatedType>>, bool,
        c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<c::AnnotatedType>, c::QualifiedNative<NativeExpressionSnapshot>, bool, bool, bool>;
    struct GCArgs { Fields fields; };
    friend struct c::NodeFactory<FormatDefinition>;
    static GCArgs prepare(c::PlanningOwnerAccess &, const c::FormatExpression &expression, NativeExpressionSnapshot snapshot, bool null_intolerant) {
        return {Fields(std::make_tuple(expression.kind(), c::qualify_native(expression.schema()), expression.options(),
            expression.time_zone_id(), expression.required_schema(), expression.variant_allow_duplicate_keys(),
            c::qualify_native(c::AnnotatedType(expression.child()->data_type(), expression.child()->type_annotations())),
            c::qualify_native(expression.result_type()), c::qualify_native(std::move(snapshot)), null_intolerant, json_pruning_domain(expression), json_round_trip_domain(expression)))};
    }
public:
    FormatDefinition(c::PlanningOwnerAccess &access, GCArgs &&args) noexcept : c::NativeFormatDefinition(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *v) const override { c::NativeFormatDefinition::Trace(v); fields_.Trace(v); }
    c::FormatExpressionKind kind() const override { return fields_.get<0>(); }
    const c::AnnotatedType &schema() const override { return fields_.get<1>().get(); }
    const c::FormatOptions &options() const override { return fields_.get<2>(); }
    const std::optional<std::string> &time_zone_id() const override { return fields_.get<3>(); }
    const std::optional<c::AnnotatedType> &required_schema() const override {
        // No CSV definition is issued by this provider; JSON has no requiredSchema.
        static const std::optional<c::AnnotatedType> none;
        return none;
    }
    bool variant_allow_duplicate_keys() const override { return fields_.get<5>(); }
    std::vector<c::AnnotatedType> input_types() const override { return {fields_.get<6>().get()}; }
    const c::AnnotatedType &result_type() const override { return fields_.get<7>().get(); }
    const std::string &debug_name() const override { static const std::string name("native_json"); return name; }
    bool deterministic() const override { return snapshot().properties.consistent && !snapshot().properties.volatile_expression; }
    bool throwable() const override { return snapshot().properties.can_throw; }
    bool null_intolerant() const override { return fields_.get<9>(); }
    // Issued only for the pinned non-strict intrinsic and the complete safe schema.
    bool can_prune_schema() const override { return fields_.get<10>(); }
    bool round_trip_qualified() const { return fields_.get<11>(); }
    bool can_eliminate_round_trip(const c::NativeFormatDefinition &other) const override {
        const auto *writer = dynamic_cast<const FormatDefinition *>(&other);
        return writer && kind() == c::FormatExpressionKind::JsonToStructs &&
            writer->kind() == c::FormatExpressionKind::StructsToJson && round_trip_qualified() && writer->round_trip_qualified() &&
            schema() == writer->schema() &&
            // Native STRUCT equality may ignore key case; JSON lookup does not.
            schema().native_type.ToString() == writer->schema().native_type.ToString() &&
            result_type() == writer->input_types()[0] && input_types()[0] == writer->result_type() &&
            snapshot().build == writer->snapshot().build && snapshot().version == writer->snapshot().version &&
            snapshot().dialect_compatibility_mode == writer->snapshot().dialect_compatibility_mode;
    }
    bool equals(const c::NativeScalarFunction &function) const override {
        const auto *other = dynamic_cast<const FormatDefinition *>(&function);
        return other && kind() == other->kind() && schema() == other->schema() && options() == other->options() &&
            time_zone_id() == other->time_zone_id() && fields_.get<6>().get() == other->fields_.get<6>().get() &&
            result_type() == other->result_type() && null_intolerant() == other->null_intolerant() &&
            can_prune_schema() == other->can_prune_schema() && round_trip_qualified() == other->round_trip_qualified() &&
            same_snapshot(snapshot(), other->snapshot());
    }
    size_t hash_code() const override { return std::hash<std::string>{}(snapshot().payload) ^ size_t(kind()); }
    const NativeExpressionSnapshot &snapshot() const { return fields_.get<8>().get(); }
private:
    const Fields fields_;
};
}
c::PlanningBorrow<const c::UnscaledValue> bind_native_unscaled_value(d::Connection &connection,
        const c::PlanningBorrow<const c::UnscaledValue> &expression) {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("UnscaledValue requires resolved input");
    const c::AnnotatedType input(expression->child()->data_type(), expression->child()->type_annotations());
    auto native = unscaled_template(connection, input);
    auto access = c::CurrentAccess::get();
    const auto definition = c::NodeFactory<DecimalDefinition>::make(access, DecimalPrimitive::UnscaledValue, input, 0, 0, false,
        snapshot_native_expression(connection, *native), native->PropagatesNullValues());
    return c::NodeFactory<c::UnscaledValue>::make(access, expression->child(), definition);
}
c::PlanningBorrow<const c::MakeDecimal> bind_native_make_decimal(d::Connection &connection,
        const c::PlanningBorrow<const c::MakeDecimal> &expression) {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("MakeDecimal requires resolved input");
    const c::AnnotatedType input(expression->child()->data_type(), expression->child()->type_annotations());
    auto native = decimal_template(connection, input, expression->precision(), expression->scale(), expression->null_on_overflow());
    auto access = c::CurrentAccess::get();
    const auto definition = c::NodeFactory<DecimalDefinition>::make(access, DecimalPrimitive::MakeDecimal, input,
        expression->precision(), expression->scale(), expression->null_on_overflow(), snapshot_native_expression(connection, *native), native->PropagatesNullValues());
    return c::NodeFactory<c::MakeDecimal>::make(access, expression->child(), expression->precision(), expression->scale(), expression->null_on_overflow(), definition);
}
d::unique_ptr<d::Expression> restore_native_unscaled_value(d::Connection &connection, const c::UnscaledValue &expression) {
    const auto *definition = expression.function() ? dynamic_cast<const DecimalDefinition *>(&*expression.function()) : nullptr;
    if (!definition || definition->kind() != DecimalPrimitive::UnscaledValue || !expression.binding_matches_input())
        throw std::invalid_argument("UnscaledValue has no matching native provider");
    return definition->restore(connection);
}
d::unique_ptr<d::Expression> restore_native_make_decimal(d::Connection &connection, const c::MakeDecimal &expression) {
    const auto *definition = expression.function() ? dynamic_cast<const DecimalDefinition *>(&*expression.function()) : nullptr;
    if (!definition || definition->kind() != DecimalPrimitive::MakeDecimal || !expression.binding_matches_input() ||
        definition->precision() != expression.precision() || definition->scale() != expression.scale() ||
        definition->null_on_overflow() != expression.null_on_overflow()) throw std::invalid_argument("MakeDecimal has no matching native provider");
    return definition->restore(connection);
}
c::PlanningBorrow<const c::FormatExpression> bind_native_format_expression(d::Connection &connection,
        const c::PlanningBorrow<const c::FormatExpression> &expression) {
    if (!expression || !expression->child()->resolved()) throw std::invalid_argument("format expression requires resolved input");
    auto native = format_template(connection, *expression);
    if (!native->GetReturnType().EqualsIncludingCollation(expression->data_type()))
        throw c::UnsupportedOptimizerPath("native format return type does not match the declared schema");
    auto access = c::CurrentAccess::get();
    const auto definition = c::NodeFactory<FormatDefinition>::make(access, *expression, snapshot_native_expression(connection, *native), native->PropagatesNullValues());
    if (expression->kind() == c::FormatExpressionKind::JsonToStructs)
        return c::NodeFactory<c::JsonToStructs>::make(access, expression->schema(), expression->options(), expression->child(),
            expression->time_zone_id(), expression->variant_allow_duplicate_keys(), definition);
    if (expression->kind() == c::FormatExpressionKind::StructsToJson)
        return c::NodeFactory<c::StructsToJson>::make(access, expression->options(), expression->child(), expression->time_zone_id(), definition);
    throw c::UnsupportedOptimizerPath("native scalar CSV provider is unavailable");
}
d::unique_ptr<d::Expression> restore_native_format_expression(d::Connection &connection, const c::FormatExpression &expression) {
    const auto *definition = expression.function() ? dynamic_cast<const FormatDefinition *>(&*expression.function()) : nullptr;
    if (!definition || !expression.binding_matches_input()) throw std::invalid_argument("format expression has no matching native provider");
    auto current = format_template(connection, expression);
    if (json_pruning_domain(expression) != definition->can_prune_schema() ||
        json_round_trip_domain(expression) != definition->round_trip_qualified() ||
        current->PropagatesNullValues() != definition->null_intolerant() ||
        !same_snapshot(definition->snapshot(), snapshot_native_expression(connection, *current)))
        throw std::invalid_argument("native format binding environment changed; rebind");
    return current;
}
c::PlanningBorrow<const c::FormatExpression> NativeFormatOptimizerBackend::bind(
        const c::PlanningBorrow<const c::FormatExpression> &expression) const {
    return bind_native_format_expression(*fields_.get<0>().get().get(), expression);
}
c::PlanningBorrow<const c::CreateNamedStruct> NativeFormatOptimizerBackend::bind_struct(
        const c::PlanningBorrow<const c::CreateNamedStruct> &expression) const {
    return CatalystExpressionCompiler(*fields_.get<0>().get().get(), c::AttributeSeq({})).bind_named_struct(expression);
}
} // namespace lemo
