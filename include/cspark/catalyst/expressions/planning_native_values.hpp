#pragma once
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/expressions/struct_field.hpp"
#include "cspark/catalyst/expressions/expr_id.hpp"
#include <duckdb/common/logical_type_info.hpp>
#include <duckdb/common/identifier.hpp>
#include <duckdb/common/types/value.hpp>
#include <typeinfo>

namespace cspark::catalyst {
namespace native_value_detail {
inline void validate_aggregate_state_extension(const duckdb::LogicalType &);
inline duckdb::LogicalType owned_type(const duckdb::LogicalType &);
}
// Fixed DuckDB 2.0.0 types.hpp/logical_type_info.hpp: accept only the exact
// builtin payload classes below. ExtensionTypeInfo and arbitrary derived infos
// may own user state and are not graph-free merely because the type id matches.
template<> struct NativeQualification<duckdb::LogicalType> {
    static duckdb::LogicalType prepare(duckdb::LogicalType value) {
        validate(value);
        return native_value_detail::owned_type(value);
    }
    static void validate(const duckdb::LogicalType &type) {
        using I = duckdb::LogicalTypeId;
        const auto &info = type.GetTypeInfo();
        if (type.HasExtensionInfo()) native_value_detail::validate_aggregate_state_extension(type);
        switch (type.id()) {
        case I::LIST: case I::MAP:
            if (typeid(info) != typeid(duckdb::ListTypeInfo)) break;
            validate(duckdb::ListType::GetChildType(type)); return;
        case I::ARRAY:
            if (typeid(info) != typeid(duckdb::ArrayTypeInfo)) break;
            validate(duckdb::ArrayType::GetChildType(type)); return;
        case I::STRUCT: case I::TUPLE: case I::VARIANT: case I::UNION:
            if (typeid(info) != typeid(duckdb::StructTypeInfo)) break;
            for (const auto &child : duckdb::StructType::GetChildTypes(type)) validate(child.second);
            return;
        case I::ANY:
            if (typeid(info) == typeid(duckdb::LogicalTypeInfo)) return;
            if (typeid(info) == typeid(duckdb::AnyTypeInfo)) {
                validate(static_cast<const duckdb::AnyTypeInfo &>(info).target_type); return;
            }
            break;
        case I::DECIMAL:
            if (typeid(info) == typeid(duckdb::DecimalTypeInfo)) return;
            break;
        case I::VARCHAR:
            if (typeid(info) == typeid(duckdb::LogicalTypeInfo) || typeid(info) == typeid(duckdb::StringTypeInfo)) return;
            break;
        case I::INVALID: case I::SQLNULL: case I::UNKNOWN: case I::TYPE:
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
// own Values. Fixed TYPE values own private serialized text; VARIANT owns its
// four-field NestedValueInfo representation. UNION uses the same exact struct
// payload with a hidden UTINYINT tag and typed-null inactive members (fixed
// types.cpp:1773/value.cpp:902). Unknown extensions, POINTER and enum
// remain rejected; the fixed aggregate-state metadata is below.
template<> struct NativeQualification<duckdb::Value> {
    static duckdb::Value prepare(duckdb::Value value) {
        validate(value);
        auto type = NativeQualification<duckdb::LogicalType>::prepare(value.type());
        if (value.IsNull()) return duckdb::Value(std::move(type));
        using P = duckdb::PhysicalType;
        switch (value.type().InternalType()) {
        case P::VARCHAR:
            // All admitted string-backed leaves (including TYPE serialized
            // bytes, BIT and BIGNUM) use StringValueInfo. BLOB_RAW copies bytes
            // without applying VARCHAR UTF validation or re-encoding TYPE.
            return duckdb::Value::BLOB_RAW(duckdb::StringValue::Get(value)).WithType(std::move(type));
        case P::LIST: case P::ARRAY: case P::STRUCT: {
            const auto &source = value.type().InternalType() == P::ARRAY
                ? duckdb::ArrayValue::GetChildren(value)
                : value.type().InternalType() == P::STRUCT
                    ? duckdb::StructValue::GetChildren(value) : duckdb::ListValue::GetChildren(value);
            duckdb::vector<duckdb::Value> children;
            duckdb::child_list_t<duckdb::LogicalType> child_types;
            children.reserve(source.size());
            child_types.reserve(source.size());
            for (const auto &child : source) {
                children.push_back(prepare(child));
                child_types.emplace_back(std::to_string(child_types.size()), children.back().type());
            }
            // Fixed value.cpp stores all three physical nested shapes in the
            // same NestedValueInfo. Matching temporary field types ensure the
            // STRUCT factory performs no child conversion. WithType only moves
            // type_: restore the exact original shape/alias/extension, without
            // LIST/ARRAY/MAP factories re-casting children or checking map keys.
            auto payload_type = duckdb::LogicalType::STRUCT(std::move(child_types));
            return duckdb::Value::STRUCT(payload_type, std::move(children)).WithType(std::move(type));
        }
        // Recreate every scalar as well: public WithType could hide an old
        // auxiliary payload behind a scalar type. Copying the source Value
        // would retain that unrelated attachment even after replacing type_.
        case P::BOOL: return duckdb::Value::BOOLEAN(value.GetValueUnsafe<bool>()).WithType(std::move(type));
        case P::INT8: return duckdb::Value::TINYINT(value.GetValueUnsafe<int8_t>()).WithType(std::move(type));
        case P::INT16: return duckdb::Value::SMALLINT(value.GetValueUnsafe<int16_t>()).WithType(std::move(type));
        case P::INT32: return duckdb::Value::INTEGER(value.GetValueUnsafe<int32_t>()).WithType(std::move(type));
        case P::INT64: return duckdb::Value::BIGINT(value.GetValueUnsafe<int64_t>()).WithType(std::move(type));
        case P::INT128: return duckdb::Value::HUGEINT(value.GetValueUnsafe<duckdb::hugeint_t>()).WithType(std::move(type));
        case P::UINT8: return duckdb::Value::UTINYINT(value.GetValueUnsafe<uint8_t>()).WithType(std::move(type));
        case P::UINT16: return duckdb::Value::USMALLINT(value.GetValueUnsafe<uint16_t>()).WithType(std::move(type));
        case P::UINT32: return duckdb::Value::UINTEGER(value.GetValueUnsafe<uint32_t>()).WithType(std::move(type));
        case P::UINT64: return duckdb::Value::UBIGINT(value.GetValueUnsafe<uint64_t>()).WithType(std::move(type));
        case P::UINT128: return duckdb::Value::UHUGEINT(value.GetValueUnsafe<duckdb::uhugeint_t>()).WithType(std::move(type));
        case P::FLOAT: return duckdb::Value::FLOAT(value.GetValueUnsafe<float>()).WithType(std::move(type));
        case P::DOUBLE: return duckdb::Value::DOUBLE(value.GetValueUnsafe<double>()).WithType(std::move(type));
        case P::INTERVAL: return duckdb::Value::INTERVAL(value.GetValueUnsafe<duckdb::interval_t>()).WithType(std::move(type));
        default: throw std::invalid_argument("unqualified planning native value storage");
        }
    }
    static void validate(const duckdb::Value &value) {
        NativeQualification<duckdb::LogicalType>::validate(value.type());
        using I = duckdb::LogicalTypeId;
        if (value.IsNull()) return;
        switch (value.type().id()) {
        case I::TYPE:
            NativeQualification<duckdb::LogicalType>::validate(duckdb::TypeValue::GetType(value));
            return;
        case I::LIST:
            for (const auto &child : duckdb::ListValue::GetChildren(value)) validate(child);
            return;
        case I::ARRAY:
            for (const auto &child : duckdb::ArrayValue::GetChildren(value)) validate(child);
            return;
        case I::STRUCT: case I::TUPLE: case I::VARIANT: case I::UNION:
            for (const auto &child : duckdb::StructValue::GetChildren(value)) validate(child);
            return;
        case I::MAP:
            for (const auto &child : duckdb::MapValue::GetChildren(value)) validate(child);
            return;
        default: return; // type qualification above already restricted the scalar domain
        }
    }
};
namespace native_value_detail {
inline duckdb::LogicalType owned_type(const duckdb::LogicalType &type) {
    // LogicalTypeInfo::Copy explicitly shares nested types in fixed 2.0.0.
    // Rebuild each admitted exact payload, then copy only closed base metadata.
    const auto &source = type.GetTypeInfo();
    duckdb::unique_ptr<duckdb::LogicalTypeInfo> info;
    if (typeid(source) == typeid(duckdb::ListTypeInfo)) {
        info = duckdb::make_uniq<duckdb::ListTypeInfo>(owned_type(duckdb::ListType::GetChildType(type)));
    } else if (typeid(source) == typeid(duckdb::ArrayTypeInfo)) {
        const auto &array = static_cast<const duckdb::ArrayTypeInfo &>(source);
        info = duckdb::make_uniq<duckdb::ArrayTypeInfo>(owned_type(array.child_type), array.size);
    } else if (typeid(source) == typeid(duckdb::StructTypeInfo)) {
        duckdb::child_list_t<duckdb::LogicalType> children;
        for (const auto &child : static_cast<const duckdb::StructTypeInfo &>(source).child_types)
            children.emplace_back(child.first, owned_type(child.second));
        info = duckdb::make_uniq<duckdb::StructTypeInfo>(std::move(children));
    } else if (typeid(source) == typeid(duckdb::AnyTypeInfo)) {
        const auto &any = static_cast<const duckdb::AnyTypeInfo &>(source);
        info = duckdb::make_uniq<duckdb::AnyTypeInfo>(owned_type(any.target_type), any.cast_score);
    } else if (typeid(source) == typeid(duckdb::DecimalTypeInfo)) {
        const auto &decimal = static_cast<const duckdb::DecimalTypeInfo &>(source);
        info = duckdb::make_uniq<duckdb::DecimalTypeInfo>(decimal.width, decimal.scale);
    } else if (typeid(source) == typeid(duckdb::StringTypeInfo)) {
        info = duckdb::make_uniq<duckdb::StringTypeInfo>(static_cast<const duckdb::StringTypeInfo &>(source).collation);
    } else {
        info = duckdb::make_uniq<duckdb::LogicalTypeInfo>(source.type);
    }
    info->alias = source.alias;
    if (source.extension_info) {
        auto extension = duckdb::make_uniq<duckdb::ExtensionTypeInfo>();
        for (const auto &entry : source.extension_info->properties)
            extension->properties.emplace(entry.first, NativeQualification<duckdb::Value>::prepare(entry.second));
        info->extension_info = std::move(extension);
    }
    return duckdb::LogicalType(type.id(), std::move(info));
}
inline void validate_aggregate_state_extension(const duckdb::LogicalType &type) {
    // DuckDB 2.0.0 aggregate_export.cpp EncodeStateParameters and
    // Create[Sorted]AggregateStateType: these are metadata Values, not function
    // callbacks or bind data. The alias does not authenticate an aggregate;
    // the existing native provider/restoration guards retain that responsibility.
    const auto info = type.GetExtensionInfo();
    if (!type.IsAggregateState() || !info || !info->modifiers.empty() ||
        !info->properties.count("function_name") || !info->properties.count("parameters"))
        throw std::invalid_argument("planning native type has unqualified extension info");
    for (const auto &entry : info->properties) {
        if (entry.first != "function_name" && entry.first != "parameters" && entry.first != "order_bys")
            throw std::invalid_argument("planning native aggregate state has unqualified metadata");
        NativeQualification<duckdb::Value>::validate(entry.second);
    }
}
} // namespace native_value_detail
template<> struct NativeQualification<Metadata> {
    // Entries is private and can only be created by Metadata(Entries), which
    // owns its standard control block; its closed recursive variant has no
    // caller-supplied pointer entry. Sharing that internal immutable block is safe.
    static Metadata prepare(Metadata value) { validate(value); return value; }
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
        auto type = NativeQualification<duckdb::LogicalType>::prepare(annotations->data_type());
        if (duckdb::StructType::IsStruct(type)) {
            auto fields = annotations->fields();
            for (auto &field : fields) {
                field.data_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(field.data_type));
                field.metadata = NativeQualification<Metadata>::prepare(std::move(field.metadata));
                field.type_annotations = prepare(std::move(field.type_annotations));
            }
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
        return AnnotatedType(NativeQualification<duckdb::LogicalType>::prepare(type.native_type), NativeQualification<TypeAnnotationsPtr>::prepare(type.annotations));
    }
    static void validate(const AnnotatedType &type) {
        NativeQualification<duckdb::LogicalType>::validate(type.native_type);
        NativeQualification<TypeAnnotationsPtr>::validate(type.annotations);
    }
};
template<> struct NativeQualification<StructField> {
    static StructField prepare(StructField field) {
        field.data_type = NativeQualification<duckdb::LogicalType>::prepare(std::move(field.data_type));
        field.metadata = NativeQualification<Metadata>::prepare(std::move(field.metadata));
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
    static std::vector<duckdb::LogicalType> prepare(std::vector<duckdb::LogicalType> values) {
        for (auto &value : values) value = NativeQualification<duckdb::LogicalType>::prepare(std::move(value));
        return values;
    }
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
