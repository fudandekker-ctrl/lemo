#include "cspark/native_planning/range.hpp"
#include <duckdb/catalog/catalog.hpp>
#include <duckdb/common/types/data_chunk.hpp>
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/catalog/catalog_entry/scalar_function_catalog_entry.hpp>
#include <duckdb/main/client_context.hpp>
#include <duckdb/parser/parsed_data/create_scalar_function_info.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <duckdb/common/types/time.hpp>
#include <duckdb/common/types/date.hpp>
#include <cmath>
#include <mutex>
#include <stdexcept>

namespace cspark {
namespace {
namespace d=duckdb;
using RangeFunctionPointer=void (*)(d::DataChunk &,d::ExpressionState &,d::Vector &);
void execute_bucket(d::DataChunk &input,d::ExpressionState &,d::Vector &result) {
    if(!input.size())return;
    const auto buckets=input.GetValue(3,0).GetValue<int64_t>();
    const auto descending=input.GetValue(4,0).GetValue<bool>(),nulls_first=input.GetValue(5,0).GetValue<bool>();
    result.SetVectorType(d::VectorType::FLAT_VECTOR);auto output=d::FlatVector::GetDataMutable<int64_t>(result);
    auto &validity=d::FlatVector::ValidityMutable(result);validity.SetAllValid(input.size());
    for(d::idx_t row=0;row<input.size();++row){
        const auto value=input.GetValue(0,row),low=input.GetValue(1,row),high=input.GetValue(2,row);
        if(buckets==1){output[row]=0;continue;}
        if(value.IsNull()){output[row]=nulls_first?0:buckets-1;continue;}
        long double fraction=0;
        if(!low.IsNull() && !high.IsNull()){
            if(value.type()==d::LogicalType::VARCHAR || value.type()==d::LogicalType::UUID || value.type()==d::LogicalType::BLOB){
                // Pinned UUID canonical text has the same order as native UUID comparison.
                auto text=[](const d::Value &v){return v.type()==d::LogicalType::UUID?v.ToString():d::StringValue::Get(v);};
                const auto a=text(low),b=text(high),v=text(value);
                size_t prefix=0;while(prefix<a.size() && prefix<b.size() && a[prefix]==b[prefix])++prefix;
                auto ordinal=[&](const std::string &text){long double n=0;for(size_t i=0;i<8;++i)n=n*257+(prefix+i<text.size()?static_cast<unsigned char>(text[prefix+i])+1:0);return n;};
                auto l=ordinal(a),h=ordinal(b);if(h>l)fraction=(ordinal(v)-l)/(h-l);
            }else{
                auto number=[](const d::Value &v)->long double{
                    if(v.type()==d::LogicalType::TIME)return v.GetValue<d::dtime_t>().value;
                    if(v.type()==d::LogicalType::TIMESTAMP_TZ)return d::TimestampTZValue::Get(v).value;
                    if(v.type()==d::LogicalType::TIMESTAMP)return v.GetValue<d::timestamp_t>().value;
                    if(v.type()==d::LogicalType::DATE)return v.GetValue<d::date_t>().days;
                    return v.DefaultCastAs(d::LogicalType::DOUBLE).GetValue<double>();
                };
                const auto l=number(low),h=number(high),v=number(value);
                if(std::isfinite(l) && std::isfinite(h) && h>l)fraction=(v-l)/(h-l);
                else if(h!=l){
                    if(std::isnan(v))fraction=1;
                    else fraction=(std::atan(v)+std::acos(-1.0L)/2)/std::acos(-1.0L);
                }
            }
        }
        if(std::isnan(fraction))fraction=1;
        fraction=std::max(0.0L,std::min(1.0L,fraction));if(descending)fraction=1-fraction;
        const auto slot=std::min<int64_t>(buckets-1,static_cast<int64_t>(fraction*buckets));
        output[row]=slot;
    }
}
std::string factory_name(const d::LogicalType &type) {
    auto result="__cspark_native_range_bucket_v1_"+std::to_string(static_cast<unsigned>(type.id()));
    if(type.id()==d::LogicalTypeId::DECIMAL)result+="_"+std::to_string(d::DecimalType::GetWidth(type))+"_"+std::to_string(d::DecimalType::GetScale(type));
    return result;
}
bool trusted_callback(const d::scalar_function_t &callback) {
    const auto pointer=callback.target<RangeFunctionPointer>();return pointer && *pointer==execute_bucket;
}
}
bool native_range_type(const d::LogicalType &type) {
    using T=d::LogicalTypeId;
    switch(type.id()) {
    case T::TINYINT:case T::SMALLINT:case T::INTEGER:case T::BIGINT:
    case T::UTINYINT:case T::USMALLINT:case T::UINTEGER:case T::UBIGINT:
    case T::DECIMAL:case T::BOOLEAN:case T::FLOAT:case T::DOUBLE:
    case T::DATE:case T::TIME:case T::TIMESTAMP:case T::TIMESTAMP_TZ:
    case T::HUGEINT:case T::UHUGEINT:case T::UUID:case T::BLOB:return true;
    case T::VARCHAR:return d::StringType::GetCollation(type).empty();
    default:return false;
    }
}
d::ScalarFunction native_range_bucket_function(const d::LogicalType &type) {
    if(!native_range_type(type))throw std::invalid_argument("native range routing type");
    d::ScalarFunction function(d::Identifier(factory_name(type)),{type,type,type,d::LogicalType::BIGINT,d::LogicalType::BOOLEAN,d::LogicalType::BOOLEAN},d::LogicalType::BIGINT,RangeFunctionPointer(execute_bucket));
    function.SetNullHandling(d::FunctionNullHandling::SPECIAL_HANDLING);return function;
}
void register_native_range_bucket(d::Connection &connection,const d::LogicalType &type) {
    static std::mutex registration_mutex;std::lock_guard<std::mutex> lock(registration_mutex);
    connection.context->RunFunctionInTransaction([&] {
        auto function=native_range_bucket_function(type);d::CreateScalarFunctionInfo info(std::move(function));
        info.on_conflict=d::OnCreateConflict::IGNORE_ON_CONFLICT;
        d::Catalog::GetSystemCatalog(*connection.context).CreateFunction(*connection.context,info);
        auto &entry=d::Catalog::GetEntry<d::ScalarFunctionCatalogEntry>(*connection.context,d::QualifiedName("system","main",d::Identifier(factory_name(type))));
        const auto actual=entry.functions.GetFunctionByArguments(*connection.context,{type,type,type,d::LogicalType::BIGINT,d::LogicalType::BOOLEAN,d::LogicalType::BOOLEAN});
        if(!trusted_callback(actual->GetFunctionCallback()) || actual->GetNullHandling()!=d::FunctionNullHandling::SPECIAL_HANDLING || (actual->HasBindExpressionCallback() || actual->HasBindCallback()))throw std::invalid_argument("native range factory registration conflict");
    });
}
bool native_range_bucket_identity(const d::BoundFunctionExpression &call) {
    const auto &children=call.GetChildren();
    if(children.size()!=6 || call.BindInfo() || call.GetReturnType()!=d::LogicalType::BIGINT || !native_range_type(children[0]->GetReturnType()))return false;
    const auto &function=call.Function();
    return function.GetName()==d::Identifier(factory_name(children[0]->GetReturnType())) && trusted_callback(function.GetFunctionCallback()) && function.GetNullHandling()==d::FunctionNullHandling::SPECIAL_HANDLING && !function.HasBindExpressionCallback() && !function.HasBindCallback() && children[1]->GetReturnType()==children[0]->GetReturnType() && children[2]->GetReturnType()==children[0]->GetReturnType();
}
} // namespace cspark
