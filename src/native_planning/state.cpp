#include "cspark/native_planning/state.hpp"
#include "cspark/duckdb/types.hpp"
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/common/vector/string_vector.hpp>
#include <duckdb/common/vector_operations/vector_operations.hpp>
#include <stdexcept>
#include <cstring>
#include <duckdb/common/constants.hpp>

namespace cspark {
namespace {
namespace d=duckdb;
const std::string prefix=std::string("CSPARK_STATE_2:")+native_fragment_build_id+":";
const std::string value_prefix=std::string("CSPARK_VALUE_2:")+native_fragment_build_id+":";
constexpr size_t max_state=8*1024*1024;
void require(bool value,const char *message) {if(!value)throw std::invalid_argument(message);}
// Byte hashing is legal only when equal values of a fixed type have identical
// envelopes. Do not admit floating point, collated text or arbitrary nested types.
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
std::string type_header(const d::LogicalType &type) {
    d::MemoryStream stream;d::BinarySerializer::Serialize(type,stream);
    std::string result=type.IsAggregateState()?prefix:value_prefix;
    result.append(reinterpret_cast<const char *>(stream.GetData()),stream.GetPosition());return result;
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
        type.InternalType() == d::LogicalType::UUID.InternalType())
        return d::LogicalType::UUID;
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
    return d::LogicalType::BLOB;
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
    require(stream.GetPosition() <= max_state, "native boundary metadata size limit");
    return std::string(reinterpret_cast<const char *>(stream.GetData()), stream.GetPosition());
}
namespace {
void check_boundary_metadata(const std::string &metadata, const std::vector<d::LogicalType> &types) {
    require(!metadata.empty() && metadata.size() <= max_state, "missing/oversized native boundary metadata");
    d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(metadata.data())), metadata.size());
    d::BinaryDeserializer decoder(stream);
    decoder.Begin();
    require(decoder.ReadProperty<uint32_t>(100, "version") == 1, "native boundary metadata version mismatch");
    require(decoder.ReadProperty<d::string>(101, "build") == native_fragment_build_id, "native boundary build mismatch");
    const auto stored = decoder.ReadProperty<d::vector<d::LogicalType>>(102, "types");
    decoder.End();
    require(stream.GetPosition() == metadata.size(), "trailing native boundary metadata");
    // LogicalType serialization may normalize bound information. Compare both
    // sides in the serialized form, as the envelope codec does, not by bytes.
    const auto expected_bytes = native_boundary_metadata(types);
    d::MemoryStream expected_stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(expected_bytes.data())), expected_bytes.size());
    d::BinaryDeserializer expected_decoder(expected_stream);
    expected_decoder.Begin();
    (void)expected_decoder.ReadProperty<uint32_t>(100, "version");
    (void)expected_decoder.ReadProperty<d::string>(101, "build");
    const auto expected = expected_decoder.ReadProperty<d::vector<d::LogicalType>>(102, "types");
    expected_decoder.End();
    require(stored.size() == expected.size(), "native boundary metadata width mismatch");
    for (size_t i = 0; i < stored.size(); ++i)
        require(stored[i].EqualsIncludingCollation(expected[i]), "native boundary function/type mismatch");
}
}
NativeBoundaryDecoder::NativeBoundaryDecoder(const std::vector<d::LogicalType> &types,
    const std::vector<uint64_t> &columns, const std::vector<std::string> &file_metadata) {
    for (const auto &metadata : file_metadata) check_boundary_metadata(metadata, types);
    verified_ = !file_metadata.empty();
    for (const auto column : columns) {
        if (column == d::COLUMN_IDENTIFIER_ROW_ID) types_.push_back(d::LogicalType::BIGINT);
        else {
            require(column < types.size(), "native I/O projected column outside layout");
            types_.push_back(types[column]);
        }
    }
}
std::string native_value_type_identity(const d::LogicalType &type) {
    require(native_value_codec_type(type), "unsupported native value identity");
    d::MemoryStream stream;
    d::BinarySerializer::Serialize(type, stream);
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
        allocate.push_back(native_value_codec_type(vector.GetType()) && types.back() == d::LogicalType::BLOB);
    }
    // Referenced scalar/business vectors do not need an intermediate data buffer.
    result->Initialize(d::Allocator::DefaultAllocator(),types,allocate,input.size());
    result->SetChildCardinality(input.size());
    for(d::idx_t column=0;column<input.ColumnCount();++column) {
        const auto &type=input.data[column].GetType();
        if(!native_value_codec_type(type)) {result->data[column].Reference(input.data[column]);continue;}
        if (types[column] != d::LogicalType::BLOB) {
            result->data[column].Reinterpret(input.data[column]);
            continue;
        }
        const auto header=type_header(type);
        auto data=d::FlatVector::GetDataMutable<d::string_t>(result->data[column]);
        for(d::idx_t row=0;row<input.size();++row) {
            d::Vector single(input.data[column],row,row+1);
            // Canonicalize absent STRUCT children before hashing wire values.
            // Aggregate state computation itself stays entirely in DuckDB.
            if(type.id()==d::LogicalTypeId::STRUCT)single.Reference(input.GetValue(column,row),d::count_t(1));
            d::MemoryStream stream;d::BinarySerializer serializer(stream);serializer.Begin();
            single.Serialize(serializer,false);serializer.End();
            require(header.size()-(type.IsAggregateState()?prefix:value_prefix).size()+stream.GetPosition()<=max_state,"native aggregate state size limit");
            std::string bytes=header;bytes.append(reinterpret_cast<const char *>(stream.GetData()),stream.GetPosition());
            data[row]=d::StringVector::AddStringOrBlob(result->data[column],bytes.data(),bytes.size());
        }
    }
    return result;
}
namespace {
d::unique_ptr<d::DataChunk> decode_boundary(d::DataChunk &input, const std::vector<d::LogicalType> &types, bool verified) {
    require(input.ColumnCount()==types.size(),"native boundary width mismatch");
    auto result=d::make_uniq<d::DataChunk>();
    d::vector<bool> allocate;
    for (const auto &type : types)
        allocate.push_back(native_value_codec_type(type) && native_boundary_storage_type(type) == d::LogicalType::BLOB);
    result->Initialize(d::Allocator::DefaultAllocator(),d::vector<d::LogicalType>(types.begin(),types.end()),allocate,input.size());
    result->SetChildCardinality(input.size());
    for(d::idx_t column=0;column<types.size();++column) {
        const auto &type=types[column];
        if(!native_value_codec_type(type)) {
            require(input.data[column].GetType().EqualsIncludingCollation(type),"native boundary column type mismatch");
            result->data[column].Reference(input.data[column]);continue;
        }
        const auto storage = native_boundary_storage_type(type);
        if (storage != d::LogicalType::BLOB) {
            require(verified, "native scalar value requires verified file metadata");
            require(input.data[column].GetType().EqualsIncludingCollation(storage), "native boundary scalar storage mismatch");
            result->data[column].Reinterpret(input.data[column]);
            continue;
        }
        require(input.data[column].GetType()==d::LogicalType::BLOB,"native boundary private column is not BLOB");
        const auto expected_header=type_header(type);
        std::string header;
        d::MemoryStream expected_stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(expected_header.data()+(type.IsAggregateState()?prefix:value_prefix).size())),
            expected_header.size()-(type.IsAggregateState()?prefix:value_prefix).size());
        d::BinaryDeserializer expected_decoder(expected_stream);expected_decoder.Begin();
        const auto expected_type=d::LogicalType::Deserialize(expected_decoder);expected_decoder.End();
        const auto &envelope_prefix=type.IsAggregateState()?prefix:value_prefix;
        d::UnifiedVectorFormat format;input.data[column].ToUnifiedFormat(format);
        const auto blobs=d::UnifiedVectorFormat::GetData<d::string_t>(format);
        for(d::idx_t row=0;row<input.size();++row) {
            const auto index=format.sel->get_index(row);
            require(format.validity.RowIsValid(index),"missing native aggregate state envelope");
            const auto bytes=blobs[index].GetData();const auto size=blobs[index].GetSize();
            require(size>envelope_prefix.size() && size<=envelope_prefix.size()+max_state &&
                std::memcmp(bytes,envelope_prefix.data(),envelope_prefix.size())==0,"native aggregate state envelope version/build/size mismatch");
            if(header.empty() || size<=header.size() || std::memcmp(bytes,header.data(),header.size())!=0) {
                d::MemoryStream type_stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(bytes+envelope_prefix.size())),size-envelope_prefix.size());
                d::BinaryDeserializer type_decoder(type_stream);type_decoder.Begin();
                const auto stored=d::LogicalType::Deserialize(type_decoder);type_decoder.End();
                require(stored.EqualsIncludingCollation(expected_type),"native aggregate state function/type mismatch");
                header.assign(bytes,envelope_prefix.size()+type_stream.GetPosition());
            }
            require(size>header.size() && size-header.size()<=max_state,"native aggregate state envelope version/build/size mismatch");
            d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(bytes+header.size())),size-header.size());
            d::Vector single(type,1);d::BinaryDeserializer decoder(stream);decoder.Begin();
            single.Deserialize(decoder,1);decoder.End();
            require(stream.GetPosition()==size-header.size(),"trailing native aggregate state bytes");
            d::VectorOperations::Copy(single,result->data[column],1,0,row);
        }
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
