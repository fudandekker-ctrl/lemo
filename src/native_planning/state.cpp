#include "cspark/native_planning/state.hpp"
#include "cspark/duckdb/types.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/common/serializer/binary_serializer.hpp>
#include <duckdb/common/serializer/binary_deserializer.hpp>
#include <duckdb/common/serializer/memory_stream.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/execution/expression_executor_state.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/planner/expression/bound_aggregate_expression.hpp>
#include <duckdb/planner/expression/bound_function_expression.hpp>
#include <duckdb/planner/logical_operator_visitor.hpp>
#include <duckdb/planner/operator/logical_aggregate.hpp>
#include <duckdb/planner/binder.hpp>
#include <mutex>
#include <stdexcept>

namespace cspark {
namespace {
namespace d=duckdb;
const std::string prefix=std::string("CSPARK_STATE_1:")+native_fragment_build_id+":";
const std::string value_prefix=std::string("CSPARK_VALUE_1:")+native_fragment_build_id+":";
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
d::LogicalType wire_type(const d::LogicalType &type) {
    d::MemoryStream stream;d::BinarySerializer::Serialize(type,stream);stream.Rewind();
    d::BinaryDeserializer reader(stream);reader.Begin();auto result=d::LogicalType::Deserialize(reader);reader.End();return result;
}
struct StateValue {
    const d::LogicalType &type;const d::Value &value;
    void Serialize(d::Serializer &serializer) const {
        serializer.WriteProperty(100,"state_type",type);serializer.WriteProperty(101,"value",value);
    }
};
struct StateData : d::FunctionData {
    d::LogicalType type,serialized_type;
    explicit StateData(d::LogicalType type_p):type(std::move(type_p)),serialized_type(wire_type(type)) {}
    d::unique_ptr<d::FunctionData> Copy() const override {return d::make_uniq<StateData>(type);}
    bool Equals(const d::FunctionData &other) const override {return type.EqualsIncludingCollation(other.Cast<StateData>().type);}
};
d::unique_ptr<d::FunctionData> bind_pack(d::BindScalarFunctionInput &input) {
    auto type=input.GetArguments()[0]->GetReturnType();
    require(type.IsAggregateState(),"state pack requires an aggregate state");
    return d::make_uniq<StateData>(std::move(type));
}
d::unique_ptr<d::FunctionData> bind_unpack(d::BindScalarFunctionInput &input) {
    const auto type=d::TypeValue::GetType(input.GetNonNullConstant(1));
    require(type.IsAggregateState(),"state unpack requires an aggregate state signature");
    input.GetBoundFunction().SetReturnType(type);
    return d::make_uniq<StateData>(type);
}
d::unique_ptr<d::FunctionData> bind_value_pack(d::BindScalarFunctionInput &input) {
    auto type=input.GetArguments()[0]->GetReturnType();
    require(private_value_type(type),"native value pack requires a canonical private value");
    return d::make_uniq<StateData>(std::move(type));
}
d::unique_ptr<d::FunctionData> bind_value_unpack(d::BindScalarFunctionInput &input) {
    const auto type=d::TypeValue::GetType(input.GetNonNullConstant(1));
    require(private_value_type(type),"native value unpack requires a canonical private value signature");
    input.GetBoundFunction().SetReturnType(type);
    return d::make_uniq<StateData>(type);
}
void serialize(d::Serializer &serializer,const d::optional_ptr<d::FunctionData> data,const d::BoundScalarFunction &) {
    serializer.WriteProperty(100,"state_type",data->Cast<StateData>().type);
}
d::unique_ptr<d::FunctionData> deserialize(d::Deserializer &deserializer,d::BoundScalarFunction &function) {
    auto type=deserializer.ReadProperty<d::LogicalType>(100,"state_type");
    const auto name=function.GetName().GetIdentifierName();
    const bool scalar=name==native_value_pack || name==native_value_unpack;
    require(scalar ? private_value_type(type) : type.IsAggregateState(),"invalid serialized state signature");
    auto binder=d::Binder::CreateBinder(deserializer.Get<d::ClientContext &>());binder->BindLogicalType(type);
    if(name==native_state_unpack || name==native_value_unpack)function.SetReturnType(type);
    return d::make_uniq<StateData>(std::move(type));
}
void pack(d::DataChunk &input,d::ExpressionState &state,d::Vector &result) {
    const auto &type=state.expr.Cast<d::BoundFunctionExpression>().BindInfo()->Cast<StateData>().type;
    result.SetVectorType(d::VectorType::FLAT_VECTOR);
    for(d::idx_t row=0;row<input.size();++row) {
        const auto value=input.GetValue(0,row);
        require(value.type().EqualsIncludingCollation(type),"state pack signature mismatch");
        d::MemoryStream stream;d::BinarySerializer::Serialize(StateValue{type,value},stream);
        require(stream.GetPosition()<=max_state,"native aggregate state size limit");
        std::string bytes=type.IsAggregateState()?prefix:value_prefix;bytes.append(reinterpret_cast<const char *>(stream.GetData()),stream.GetPosition());
        result.SetValue(row,d::Value::BLOB_RAW(bytes));
    }
}
void unpack(d::DataChunk &input,d::ExpressionState &state,d::Vector &result) {
    const auto &binding=state.expr.Cast<d::BoundFunctionExpression>().BindInfo()->Cast<StateData>();
    const auto &type=binding.type;
    const auto &envelope_prefix=type.IsAggregateState()?prefix:value_prefix;
    result.SetVectorType(d::VectorType::FLAT_VECTOR);
    for(d::idx_t row=0;row<input.size();++row) {
        const auto blob=input.GetValue(0,row);
        require(!blob.IsNull(),"missing native aggregate state envelope");
        const auto &bytes=d::StringValue::Get(blob);
        require(bytes.size()>envelope_prefix.size() && bytes.size()-envelope_prefix.size()<=max_state && bytes.compare(0,envelope_prefix.size(),envelope_prefix)==0,
            "native aggregate state envelope version/build/size mismatch");
        d::MemoryStream stream(reinterpret_cast<d::data_ptr_t>(const_cast<char *>(bytes.data()+envelope_prefix.size())),bytes.size()-envelope_prefix.size());
        d::BinaryDeserializer decoder(stream);decoder.Begin();
        const auto stored_type=decoder.ReadProperty<d::LogicalType>(100,"state_type");
        require(stored_type.EqualsIncludingCollation(binding.serialized_type),"native aggregate state function/type mismatch");
        decoder.Set<const d::LogicalType &>(type);
        auto value=decoder.ReadProperty<d::Value>(101,"value");decoder.End();
        require(stream.GetPosition()==bytes.size()-envelope_prefix.size(),"trailing native aggregate state bytes");
        require(value.type().EqualsIncludingCollation(type),"native aggregate state function/type mismatch");
        result.SetValue(row,value);
    }
}
struct StateVisitor : d::LogicalOperatorVisitor {
    bool found=false;
    d::unique_ptr<d::Expression> VisitReplace(d::BoundFunctionExpression &expression,d::unique_ptr<d::Expression> *) override {
        const auto name=expression.Function().GetName().GetIdentifierName();
        found=found || name==native_state_pack || name==native_state_unpack || name==native_value_pack || name==native_value_unpack;return nullptr;
    }
};
}
bool native_value_codec_type(const d::LogicalType &type) {
    return type.IsAggregateState() || private_value_type(type);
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
void register_native_state_functions(d::Connection &connection) {
    static std::mutex mutex;std::lock_guard<std::mutex> lock(mutex);
    connection.context->RunFunctionInTransaction([&] {
        for(bool scalar:{false,true}) for(bool decode:{false,true}) {
            const auto name=scalar ? (decode?native_value_unpack:native_value_pack) : (decode?native_state_unpack:native_state_pack);
            const auto bind=scalar ? (decode?bind_value_unpack:bind_value_pack) : (decode?bind_unpack:bind_pack);
            d::ScalarFunction function(d::Identifier(name),
                decode?d::vector<d::LogicalType>{d::LogicalType::BLOB,d::LogicalType::TYPE()}:d::vector<d::LogicalType>{d::LogicalType::ANY},
                decode?d::LogicalType::ANY:d::LogicalType::BLOB,decode?unpack:pack);
            function.SetBindCallback(bind);function.SetFallible();
            function.SetSerializeCallback(serialize);function.SetDeserializeCallback(deserialize);
            function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);
            d::CreateScalarFunctionInfo info(std::move(function));info.on_conflict=d::OnCreateConflict::IGNORE_ON_CONFLICT;
            d::Catalog::GetSystemCatalog(*connection.context).CreateFunction(*connection.context,info);
            auto &entry=d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,
                d::QualifiedName("system","main",d::Identifier(name)));
            const auto args=decode?d::vector<d::LogicalType>{d::LogicalType::BLOB,d::LogicalType::TYPE()}:d::vector<d::LogicalType>{d::LogicalType::ANY};
            require(entry.functions.GetFunctionByArguments(*connection.context,args)->GetBindCallback()==bind,"state codec registration conflict");
        }
    });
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
bool native_state_fragment(d::LogicalOperator &op) {StateVisitor visitor;visitor.VisitOperator(op);return visitor.found;}
}
