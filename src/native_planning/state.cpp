#include "cspark/native_planning/state.hpp"
#include "cspark/duckdb/types.hpp"
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/extension_type_info.hpp>
#include <map>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/vector/struct_vector.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <stdexcept>
#include <cstring>
#include <cstddef>
#include <type_traits>
#include <duckdb/common/hugeint.hpp>
#include <duckdb/common/uhugeint.hpp>
#include <duckdb/common/constants.hpp>

namespace cspark {
namespace {
namespace d=duckdb;
constexpr size_t max_metadata_bytes=8*1024*1024;
void require(bool value,const char *message) {if(!value)throw std::invalid_argument(message);}
// Private routing requires equal values to have identical storage hashes.
// Do not admit floating point, collated text or arbitrary nested value types.
bool canonical_value_type(const d::LogicalType &type) {
    if (!type.IsComplete() || type.IsAggregateState()) return false;
    if (type.id() == d::LogicalTypeId::STRUCT) {
        for (const auto &child : d::StructType::GetChildTypes(type))
            if (!canonical_value_type(child.second)) return false;
        return true;
    }
    if (type.id() == d::LogicalTypeId::HUGEINT || type.id() == d::LogicalTypeId::UHUGEINT) return true;
    if (type.id() == d::LogicalTypeId::FLOAT || type.id() == d::LogicalTypeId::DOUBLE) return false;
    try { (void)encode_duckdb_type(type); return true; }
    catch (const UnsupportedTypeEncoding &) { return false; }
}
bool private_value_type(const d::LogicalType &type) {
    return (type.id() == d::LogicalTypeId::HUGEINT || type.id() == d::LogicalTypeId::UHUGEINT ||
            type.id() == d::LogicalTypeId::STRUCT) && canonical_value_type(type);
}
bool unsigned_wide_boundary(const d::LogicalType &type) {
    return type.id() == d::LogicalTypeId::UHUGEINT && type.IsComplete() &&
        type.InternalType() == d::PhysicalType::UINT128;
}
// UINT128 and UUID use distinct C++ objects. Copy their fixed-width object
// representations at I/O rather than aliasing an unsigned vector as hugeint_t.
template <class Source, class Target>
void copy_wide_boundary(const d::Vector &source, d::Vector &target, d::idx_t count) {
    static_assert(std::is_trivially_copyable<Source>::value && std::is_trivially_copyable<Target>::value,
        "wide boundary requires trivially copyable storage");
    static_assert(std::is_standard_layout<Source>::value && std::is_standard_layout<Target>::value,
        "wide boundary requires standard layout");
    static_assert(sizeof(Source) == 16 && sizeof(Target) == 16 &&
        offsetof(Source, lower) == offsetof(Target, lower) &&
        offsetof(Source, upper) == offsetof(Target, upper), "wide boundary layout changed");
    if (!count) return;
    auto flat = d::Vector::Ref(source);
    flat.Flatten();
    std::memcpy(d::FlatVector::GetDataMutable<Target>(target),
        d::FlatVector::GetData<Source>(flat), count * sizeof(Source));
    d::FlatVector::ValidityMutable(target).Copy(d::FlatVector::Validity(flat), count);
}
bool struct_storage_type(const d::LogicalType &type, d::LogicalType &storage, unsigned depth = 0,
    size_t *nodes = nullptr) {
    size_t root_nodes = 0;
    if (!nodes) nodes = &root_nodes;
    if (depth > 32 || ++*nodes > 10000 || !type.IsComplete()) return false;
    if (type.id() != d::LogicalTypeId::STRUCT) {
        try {
            storage = native_boundary_storage_type(type);
            (void)encode_duckdb_type(storage);
            return true;
        }
        catch (const UnsupportedTypeEncoding &) { return false; }
    }
    const auto &fields = d::StructType::GetChildTypes(type);
    if (fields.empty()) return false; // Parquet explicitly rejects empty STRUCT.
    d::child_list_t<d::LogicalType> children;
    for (const auto &field : fields) {
        d::LogicalType child;
        if (!struct_storage_type(field.second, child, depth + 1, nodes)) return false;
        children.emplace_back(field.first, std::move(child));
    }
    storage = d::LogicalType::STRUCT(std::move(children));
    try { (void)encode_duckdb_storage_type(storage); return true; }
    catch (const std::invalid_argument &) { return false; }
}
// Build independent STRUCT containers. Leaf buffers remain read-only borrowed
// views unless unsigned layout conversion or ancestor NULL masking requires copy.
d::Vector adapt_struct_boundary(const d::Vector &source, const d::LogicalType &native,
    bool encode, d::idx_t count, const d::ValidityMask *ancestor = nullptr) {
    auto target_type = native;
    if (encode) {
        // Nested state fields need the proven recursive storage mapping even
        // when that child STRUCT is not itself a canonical comparison key.
        if (native.id() == d::LogicalTypeId::STRUCT)
            require(struct_storage_type(native, target_type), "unproved STRUCT boundary storage");
        else target_type = native_boundary_storage_type(native);
    }
    if (native.id() == d::LogicalTypeId::STRUCT) {
        require(source.GetVectorType() == d::VectorType::FLAT_VECTOR ||
            source.GetVectorType() == d::VectorType::CONSTANT_VECTOR, "unsupported STRUCT boundary vector representation");
        d::UnifiedVectorFormat format;
        source.ToUnifiedFormat(format);
        d::ValidityMask validity(count);
        for (d::idx_t row = 0; row < count; ++row)
            if (!format.validity.RowIsValid(format.sel->get_index(row)) ||
                (ancestor && !ancestor->RowIsValid(row))) validity.SetInvalid(row);
        const auto &fields = d::StructType::GetChildTypes(native);
        const auto &inputs = d::StructVector::GetEntries(source);
        require(fields.size() == inputs.size(), "STRUCT boundary child count mismatch");
        // Construct the native container from the adapted child views. The
        // type/capacity constructor would allocate all payloads just to replace
        // them; only NULL masking and unsigned conversion need owned leaves.
        d::vector<d::Vector> children;
        for(size_t i=0;i<fields.size();++i)
            children.push_back(adapt_struct_boundary(inputs[i],fields[i].second,encode,count,
                encode?&validity:nullptr));
        d::Vector result(target_type,d::make_buffer<d::VectorStructBuffer>(std::move(children),d::capacity_t(count)));
        d::FlatVector::ValidityMutable(result).Copy(validity, count);
        return result;
    }
    d::Vector result(target_type, nullptr);
    if (unsigned_wide_boundary(native)) {
        result.Initialize(d::VectorDataInitialization::UNINITIALIZED, count);
        if (encode) copy_wide_boundary<d::uhugeint_t, d::hugeint_t>(source, result, count);
        else copy_wide_boundary<d::hugeint_t, d::uhugeint_t>(source, result, count);
    } else result.Reinterpret(source);
    if (ancestor && ancestor->CanHaveNull() && count) {
        // A new flat buffer also owns its validity; do not modify a shared leaf.
        if (!unsigned_wide_boundary(native)) {
            d::Vector copied(target_type, count);
            d::VectorOperations::Copy(result, copied, count, 0, 0);
            result.Reference(copied);
        }
        auto &validity = d::FlatVector::ValidityMutable(result);
        for (d::idx_t row = 0; row < count; ++row)
            if (!ancestor->RowIsValid(row)) validity.SetInvalid(row);
    }
    return result;
}

}
bool native_value_codec_type(const d::LogicalType &type) {
    return type.IsAggregateState() || private_value_type(type);
}
d::LogicalType native_boundary_storage_type(const d::LogicalType &type) {
    if (!native_value_codec_type(type)) return type;
    // Pinned DuckDB stores both HUGEINT and UUID as hugeint_t. UUID's
    // Parquet path is a reversible 16-byte column, unlike HUGEINT -> DOUBLE.
    // This is only an I/O view: no UUID cast/function enters the native plan.
    if (type.id() == d::LogicalTypeId::HUGEINT && type.IsComplete() &&
        type.InternalType() == d::LogicalType(d::LogicalType::UUID).InternalType())
        return d::LogicalType::UUID;
    if (unsigned_wide_boundary(type)) return d::LogicalType::UUID;
    if (type.id() == d::LogicalTypeId::STRUCT) {
        d::LogicalType storage;
        if (struct_storage_type(type, storage)) return storage;
        throw UnsupportedTypeEncoding(type);
    }
    bool scalar = false;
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
    case d::LogicalTypeId::FLOAT:
    case d::LogicalTypeId::DOUBLE:
    case d::LogicalTypeId::DECIMAL:
    case d::LogicalTypeId::DATE:
    case d::LogicalTypeId::TIME:
    case d::LogicalTypeId::TIMESTAMP:
    case d::LogicalTypeId::TIMESTAMP_TZ:
    case d::LogicalTypeId::UUID: scalar = true; break;
    default: break;
    }
    if (type.IsAggregateState() && scalar) {
        // Reconstruct a public type, dropping only the state alias/extension.
        // Other admitted states keep their exact public scalar layout.
        auto storage = type.id() == d::LogicalTypeId::DECIMAL
            ? d::LogicalType::DECIMAL(d::DecimalType::GetWidth(type), d::DecimalType::GetScale(type))
            : d::LogicalType(type.id());
        if (storage.InternalType() == type.InternalType()) {
            try {
                (void)encode_duckdb_type(storage);
                return storage;
            } catch (const UnsupportedTypeEncoding &) { }
        }
    }
    throw UnsupportedTypeEncoding(type);
}
std::string native_boundary_metadata(const std::vector<d::LogicalType> &types) {
    require(!types.empty() && types.size() <= 10000, "native boundary schema width limit");
    d::MemoryStream stream;
    d::BinarySerializer serializer(stream);
    serializer.Begin();
    serializer.WriteProperty(100, "version", uint32_t(1));
    serializer.WriteProperty(101, "build", std::string(native_fragment_build_id));
    serializer.WriteProperty(102, "types", d::vector<d::LogicalType>(types.begin(), types.end()));
    serializer.End();
    require(stream.GetPosition() <= max_metadata_bytes, "native boundary metadata size limit");
    return std::string(reinterpret_cast<const char *>(stream.GetData()), stream.GetPosition());
}
namespace {
d::vector<d::LogicalType> read_boundary_metadata_types(const std::string &metadata) {
    require(!metadata.empty() && metadata.size() <= max_metadata_bytes, "missing/oversized native boundary metadata");
    d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(metadata.data())), metadata.size());
    d::BinaryDeserializer decoder(stream);
    decoder.Begin();
    require(decoder.ReadProperty<uint32_t>(100, "version") == 1, "native boundary metadata version mismatch");
    require(decoder.ReadProperty<d::string>(101, "build") == native_fragment_build_id, "native boundary build mismatch");
    const auto stored = decoder.ReadProperty<d::vector<d::LogicalType>>(102, "types");
    decoder.End();
    require(stream.GetPosition() == metadata.size(), "trailing native boundary metadata");
    return stored;
}
void check_boundary_metadata(const std::string &metadata,const d::vector<d::LogicalType> &expected) {
    const auto stored=read_boundary_metadata_types(metadata);
    require(stored.size() == expected.size(), "native boundary metadata width mismatch");
    for (size_t i = 0; i < stored.size(); ++i)
        require(stored[i].EqualsIncludingCollation(expected[i]), "native boundary function/type mismatch");
}
}
NativeBoundaryDecoder::NativeBoundaryDecoder(const std::vector<d::LogicalType> &types,
    const std::vector<uint64_t> &columns, const std::vector<std::string> &file_metadata) {
    // Normalize the expected identity once per binding, not per file/thread.
    if(!file_metadata.empty()) {
        const auto expected=read_boundary_metadata_types(native_boundary_metadata(types));
        for(const auto &metadata:file_metadata)check_boundary_metadata(metadata,expected);
    }
    verified_ = !file_metadata.empty();
    for (const auto column : columns) {
        if (column == d::COLUMN_IDENTIFIER_ROW_ID) types_.push_back(d::LogicalType::BIGINT);
        else {
            require(column < types.size(), "native I/O projected column outside layout");
            types_.push_back(types[column]);
        }
    }
}
NativeBoundaryDecoder NativeBoundaryDecoder::project(const std::vector<uint64_t> &columns) const {
    auto result=*this;result.types_.clear();
    for(auto column:columns) {
        if(column==d::COLUMN_IDENTIFIER_ROW_ID)result.types_.push_back(d::LogicalType::BIGINT);
        else {
            require(column<types_.size(),"native I/O projected column outside layout");
            result.types_.push_back(types_[column]);
        }
    }
    return result;
}
std::string native_value_type_identity(const d::LogicalType &type) {
    require(native_value_codec_type(type), "unsupported native value identity");
    // Extension properties are semantically unordered. Native Copy/Deserialize
    // can reverse their iteration order; comparison identities must not depend
    // on that incidental order. Keep the native representation and all values,
    // but rebuild the property map in one deterministic insertion order.
    auto canonical=type;
    if(type.HasExtensionInfo()) {
        const auto &original=*type.GetExtensionInfo();
        auto info=d::make_uniq<d::ExtensionTypeInfo>();info->modifiers=original.modifiers;
        const std::map<std::string,d::Value> properties(original.properties.begin(),original.properties.end());
        for(const auto &property:properties)info->properties.emplace(property.first,property.second);
        canonical=type.WithExtensionInfo(std::move(info));
        require(canonical.EqualsIncludingCollation(type),"canonical state type changed native semantics");
    }
    d::MemoryStream stream;
    d::BinarySerializer::Serialize(canonical, stream);
    static constexpr char hex[] = "0123456789abcdef";
    std::string identity = std::string(native_fragment_build_id) + ":";
    for (size_t i = 0; i < stream.GetPosition(); ++i) {
        const auto byte = stream.GetData()[i];
        identity.push_back(hex[byte >> 4]); identity.push_back(hex[byte & 15]);
    }
    return identity;
}
std::string native_state_type_identity(const d::LogicalType &type) {
    require(type.IsAggregateState(), "state identity requires an aggregate state");
    return native_value_type_identity(type);
}
d::unique_ptr<d::DataChunk> encode_native_boundary(d::DataChunk &input) {
    auto result=d::make_uniq<d::DataChunk>(); d::vector<d::LogicalType> types;
    d::vector<bool> allocate;
    for(const auto &vector:input.data) {
        types.push_back(native_boundary_storage_type(vector.GetType()));
        allocate.push_back(unsigned_wide_boundary(vector.GetType()));
    }
    result->Initialize(d::Allocator::DefaultAllocator(),types,allocate,input.size());
    result->SetChildCardinality(input.size());
    for(d::idx_t column=0;column<input.ColumnCount();++column) {
        const auto &type=input.data[column].GetType();
        if(!native_value_codec_type(type)) result->data[column].Reference(input.data[column]);
        else if(types[column].id()==d::LogicalTypeId::STRUCT)
            result->data[column].Reference(adapt_struct_boundary(input.data[column],type,true,input.size()));
        else if(unsigned_wide_boundary(type))
            copy_wide_boundary<d::uhugeint_t,d::hugeint_t>(input.data[column],result->data[column],input.size());
        else result->data[column].Reinterpret(input.data[column]);
    }
    return result;
}
namespace {
d::unique_ptr<d::DataChunk> decode_boundary(d::DataChunk &input, const std::vector<d::LogicalType> &types, bool verified) {
    require(input.ColumnCount()==types.size(),"native boundary width mismatch");
    auto result=d::make_uniq<d::DataChunk>();
    d::vector<bool> allocate;
    for(const auto &type:types) {
        (void)native_boundary_storage_type(type);
        allocate.push_back(unsigned_wide_boundary(type));
    }
    result->Initialize(d::Allocator::DefaultAllocator(),d::vector<d::LogicalType>(types.begin(),types.end()),allocate,input.size());
    result->SetChildCardinality(input.size());
    for(d::idx_t column=0;column<types.size();++column) {
        const auto &type=types[column];
        if(!native_value_codec_type(type)) {
            require(input.data[column].GetType().EqualsIncludingCollation(type),"native boundary column type mismatch");
            result->data[column].Reference(input.data[column]);continue;
        }
        const auto storage=native_boundary_storage_type(type);
        require(verified,"native scalar value requires verified file metadata");
        require(input.data[column].GetType().EqualsIncludingCollation(storage),"native boundary scalar storage mismatch");
        if(storage.id()==d::LogicalTypeId::STRUCT)
            result->data[column].Reference(adapt_struct_boundary(input.data[column],type,false,input.size()));
        else if(unsigned_wide_boundary(type))
            copy_wide_boundary<d::hugeint_t,d::uhugeint_t>(input.data[column],result->data[column],input.size());
        else result->data[column].Reinterpret(input.data[column]);
    }
    return result;
}
}
d::unique_ptr<d::DataChunk> decode_native_boundary(d::DataChunk &input, const std::vector<d::LogicalType> &types) {
    return decode_boundary(input, types, false);
}
d::unique_ptr<d::DataChunk> NativeBoundaryDecoder::decode(d::DataChunk &input) const {
    require(verified_ || !input.size(), "native boundary input has no verified file");
    return decode_boundary(input, types_, verified_);
}
bool native_partial_aggregate(d::LogicalOperator &op) {
    if(op.type!=d::LogicalOperatorType::LOGICAL_AGGREGATE_AND_GROUP_BY || op.expressions.empty())return false;
    const auto &grouped=op.Cast<d::LogicalAggregate>();
    if(grouped.grouping_sets.size()>1 || !grouped.grouping_functions.empty())return false;
    if(!grouped.grouping_sets.empty() && grouped.grouping_sets[0].size()!=grouped.groups.size())return false;
    for(const auto &expression:op.expressions) {
        if(expression->GetExpressionClass()!=d::ExpressionClass::BOUND_AGGREGATE)return false;
        const auto &aggregate=expression->Cast<d::BoundAggregateExpression>();
        if(!aggregate.GetReturnType().IsAggregateState() || aggregate.StateExportMode()!=d::AggregateStateExportMode::STATE_EXPORT || aggregate.IsDistinct())return false;
    }
    return true;
}
bool native_state_fragment(d::LogicalOperator &op) {
    for(const auto &type:op.types)if(native_value_codec_type(type))return true;
    for(const auto &source:native_fragment_sources(op))for(const auto &type:source.types)
        if(native_value_codec_type(type))return true;
    return false;
}
}
