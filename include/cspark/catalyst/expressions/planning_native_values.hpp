#pragma once
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
#include "cspark/catalyst/expressions/expr_id.hpp"
#include <duckdb/common/logical_type_info.hpp>
#include <duckdb/common/identifier.hpp>
#include <duckdb/common/types/value.hpp>
#include <typeinfo>

namespace cspark::catalyst {
// Fixed DuckDB 2.0.0 types.hpp/logical_type_info.hpp: accept only the exact
// builtin payload classes below. ExtensionTypeInfo and arbitrary derived infos
// may own user state and are not graph-free merely because the type id matches.
template<> struct NativeQualification<duckdb::LogicalType> {
    static duckdb::LogicalType prepare(duckdb::LogicalType value) { return value; }
    static void validate(const duckdb::LogicalType &type) {
        using I = duckdb::LogicalTypeId;
        const auto &info = type.GetTypeInfo();
        if (type.HasExtensionInfo()) throw std::invalid_argument("planning native type has unqualified extension info");
        switch (type.id()) {
        case I::LIST: case I::MAP:
            if (typeid(info) != typeid(duckdb::ListTypeInfo)) break;
            validate(duckdb::ListType::GetChildType(type)); return;
        case I::ARRAY:
            if (typeid(info) != typeid(duckdb::ArrayTypeInfo)) break;
            validate(duckdb::ArrayType::GetChildType(type)); return;
        case I::STRUCT: case I::TUPLE:
            if (typeid(info) != typeid(duckdb::StructTypeInfo)) break;
            for (const auto &child : duckdb::StructType::GetChildTypes(type)) validate(child.second);
            return;
        case I::DECIMAL:
            if (typeid(info) == typeid(duckdb::DecimalTypeInfo)) return;
            break;
        case I::VARCHAR:
            if (typeid(info) == typeid(duckdb::LogicalTypeInfo) || typeid(info) == typeid(duckdb::StringTypeInfo)) return;
            break;
        case I::INVALID: case I::SQLNULL: case I::UNKNOWN:
        case I::BOOLEAN: case I::TINYINT: case I::SMALLINT: case I::INTEGER: case I::BIGINT:
        case I::UTINYINT: case I::USMALLINT: case I::UINTEGER: case I::UBIGINT:
        case I::HUGEINT: case I::UHUGEINT: case I::FLOAT: case I::DOUBLE:
        case I::DATE: case I::TIME: case I::TIME_NS: case I::TIME_TZ:
        case I::TIMESTAMP: case I::TIMESTAMP_SEC: case I::TIMESTAMP_MS: case I::TIMESTAMP_NS:
        case I::TIMESTAMP_TZ: case I::TIMESTAMP_TZ_NS: case I::INTERVAL:
        case I::CHAR: case I::BLOB: case I::UUID: case I::BIT: case I::BIGNUM:
            if (typeid(info) == typeid(duckdb::LogicalTypeInfo)) return;
            break;
        default: break;
        }
        throw std::invalid_argument("unqualified planning native type: " + type.ToString());
    }
};
// Value's auxiliary payload is private to the fixed engine. The admitted
// builtin scalar constructors own text/scalars; list/struct/array recursively
// own Values. POINTER, custom/extension, enum, union and aggregate-state values
// remain rejected until their exact native payload receives a reviewed owner.
template<> struct NativeQualification<duckdb::Value> {
    static duckdb::Value prepare(duckdb::Value value) { return value; }
    static void validate(const duckdb::Value &value) {
        NativeQualification<duckdb::LogicalType>::validate(value.type());
        using I = duckdb::LogicalTypeId;
        if (value.IsNull()) return;
        switch (value.type().id()) {
        case I::LIST:
            for (const auto &child : duckdb::ListValue::GetChildren(value)) validate(child);
            return;
        case I::ARRAY:
            for (const auto &child : duckdb::ArrayValue::GetChildren(value)) validate(child);
            return;
        case I::STRUCT: case I::TUPLE:
            for (const auto &child : duckdb::StructValue::GetChildren(value)) validate(child);
            return;
        case I::MAP:
            for (const auto &child : duckdb::MapValue::GetChildren(value)) validate(child);
            return;
        default: return; // type qualification above already restricted the scalar domain
        }
    }
};
template<> struct NativeQualification<Metadata> {
    static Metadata prepare(Metadata value) { return value; }
    static void validate(const Metadata &metadata) {
        for (const auto &entry : metadata.entries()) std::visit([](const auto &value) {
            using T = std::decay_t<decltype(value)>;
            if constexpr (std::is_same_v<T, Metadata>) validate(value);
            else if constexpr (std::is_same_v<T, std::vector<Metadata>>) for (const auto &item : value) validate(item);
        }, entry.second.value);
    }
};
template<> struct NativeQualification<TypeAnnotationsPtr> {
    static TypeAnnotationsPtr prepare(TypeAnnotationsPtr annotations) {
        if (!annotations) return {};
        const auto &type = annotations->data_type();
        NativeQualification<duckdb::LogicalType>::validate(type);
        if (duckdb::StructType::IsStruct(type)) {
            auto fields = annotations->fields();
            for (auto &field : fields) field.type_annotations = prepare(field.type_annotations);
            return TypeAnnotations::struct_type(type, std::move(fields));
        }
        const auto &children = annotations->children();
        if (type.id() == duckdb::LogicalTypeId::LIST || type.id() == duckdb::LogicalTypeId::ARRAY)
            return TypeAnnotations::collection(type, annotations->contains_null().value(), prepare(children.at(0)));
        if (type.id() == duckdb::LogicalTypeId::MAP)
            return TypeAnnotations::map(type, annotations->contains_null().value(), prepare(children.at(0)), prepare(children.at(1)));
        throw std::invalid_argument("unqualified planning annotation payload");
    }
    static void validate(const TypeAnnotationsPtr &annotations) {
        if (!annotations) return; // unknown metadata remains an explicit supported value
        NativeQualification<duckdb::LogicalType>::validate(annotations->data_type());
        for (const auto &field : annotations->fields()) {
            NativeQualification<duckdb::LogicalType>::validate(field.data_type);
            NativeQualification<Metadata>::validate(field.metadata);
            validate(field.type_annotations);
        }
        for (const auto &child : annotations->children()) validate(child);
    }
};
template<> struct NativeQualification<AnnotatedType> {
    static AnnotatedType prepare(AnnotatedType type) {
        return AnnotatedType(type.native_type, NativeQualification<TypeAnnotationsPtr>::prepare(type.annotations));
    }
    static void validate(const AnnotatedType &type) {
        NativeQualification<duckdb::LogicalType>::validate(type.native_type);
        NativeQualification<TypeAnnotationsPtr>::validate(type.annotations);
    }
};
template<> struct NativeQualification<StructField> {
    static StructField prepare(StructField field) {
        field.type_annotations = NativeQualification<TypeAnnotationsPtr>::prepare(std::move(field.type_annotations));
        return field;
    }
    static void validate(const StructField &field) {
        NativeQualification<duckdb::LogicalType>::validate(field.data_type);
        NativeQualification<Metadata>::validate(field.metadata);
        NativeQualification<TypeAnnotationsPtr>::validate(field.type_annotations);
    }
};
template<> struct NativeQualification<std::vector<duckdb::LogicalType>> {
    static std::vector<duckdb::LogicalType> prepare(std::vector<duckdb::LogicalType> values) { return values; }
    static void validate(const std::vector<duckdb::LogicalType> &types) {
        for (const auto &type : types) NativeQualification<duckdb::LogicalType>::validate(type);
    }
};
// These exact final values own only native integer/byte or text identity.
template<> struct NativeQualification<ExprId> { static ExprId prepare(ExprId value) noexcept { return value; } static void validate(const ExprId &) noexcept {} };
template<> struct NativeQualification<duckdb::Identifier> { static duckdb::Identifier prepare(duckdb::Identifier value) { return value; } static void validate(const duckdb::Identifier &) noexcept {} };
template<> struct PlanningFieldTraits<ExprId> {
    static constexpr bool allowed = true, graph_free = true;
    static void trace(cppgc::Visitor *, const ExprId &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const ExprId &) noexcept {}
};
template<> struct PlanningFieldTraits<duckdb::Identifier> {
    static constexpr bool allowed = true, graph_free = true;
    static void trace(cppgc::Visitor *, const duckdb::Identifier &) noexcept {}
    static void pin_into(PlanningOwnerAccess &, const duckdb::Identifier &) noexcept {}
};
template<> struct PlanningNativePolicy<ExprIdHash> : std::true_type {};
template<> struct PlanningNativePolicy<std::equal_to<ExprId>> : std::true_type {};
} // namespace cspark::catalyst
