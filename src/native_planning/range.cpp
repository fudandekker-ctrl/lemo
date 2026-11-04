#include "cspark/native_planning/range.hpp"
#include <duckdb/common/vector/flat_vector.hpp>
#include <duckdb/common/types/timestamp.hpp>
#include <duckdb/common/types/time.hpp>
#include <duckdb/common/types/date.hpp>
#include <duckdb/common/types/hugeint.hpp>
#include <algorithm>
#include <cmath>
#include <stdexcept>

namespace cspark {
namespace {
namespace d=duckdb;
struct BatchView {
    d::UnifiedVectorFormat format;
    BatchView(d::Vector &vector, d::idx_t count) { vector.ToUnifiedFormat(count,format); }
    bool valid(d::idx_t row) const { return format.validity.RowIsValid(format.sel->get_index(row)); }
    template<class T> const T &at(d::idx_t row) const {
        return d::UnifiedVectorFormat::GetData<T>(format)[format.sel->get_index(row)];
    }
};
template<class T> double numeric_double(T value) { return static_cast<double>(value); }
double numeric_double(d::hugeint_t value) { return d::Hugeint::Cast<double>(value); }
long double numeric_fraction(long double value,long double low,long double high) {
    if(std::isfinite(low) && std::isfinite(high) && high>low)return (value-low)/(high-low);
    if(high!=low) {
        if(std::isnan(value))return 1;
        return (std::atan(value)+std::acos(-1.0L)/2)/std::acos(-1.0L);
    }
    return 0;
}
template<class Fraction>
void assign_batch(const BatchView &key,d::idx_t count,uint32_t buckets,bool descending,bool nulls_first,
                  int64_t *output,Fraction fraction) {
    for(d::idx_t row=0;row<count;++row) {
        if(buckets==1){output[row]=0;continue;}
        if(!key.valid(row)){output[row]=nulls_first?0:buckets-1;continue;}
        auto value=fraction(row);
        if(std::isnan(value))value=1;
        value=std::max(0.0L,std::min(1.0L,value));
        if(descending)value=1-value;
        output[row]=std::min<int64_t>(buckets-1,static_cast<int64_t>(value*buckets));
    }
}
template<class T,class Number>
void route_numbers(const BatchView &key,const BatchView &low,const BatchView &high,d::idx_t count,
                   uint32_t buckets,bool descending,bool nulls_first,int64_t *output,Number number) {
    const bool valid=low.valid(0) && high.valid(0);
    const long double l=valid?number(low.at<T>(0)):0,h=valid?number(high.at<T>(0)):0;
    assign_batch(key,count,buckets,descending,nulls_first,output,[&](d::idx_t row) {
        return valid?numeric_fraction(number(key.at<T>(row)),l,h):0;
    });
}
// Read ordered UUID bytes directly from its two integer words. No UUID text,
// temporary string, or binary envelope is constructed for a routed value.
uint8_t uuid_byte(const d::hugeint_t &value,size_t index) {
    const auto word=index<8?(uint64_t(value.upper)^(uint64_t(1)<<63)):value.lower;
    return uint8_t(word>>((7-index%8)*8));
}
template<class T,class Length,class Byte>
void route_bytes(const BatchView &key,const BatchView &low,const BatchView &high,d::idx_t count,
                 uint32_t buckets,bool descending,bool nulls_first,int64_t *output,Length length,Byte byte) {
    const bool valid=low.valid(0) && high.valid(0);
    size_t prefix=0;
    if(valid) {
        const auto &a=low.at<T>(0),&b=high.at<T>(0);
        while(prefix<length(a) && prefix<length(b) && byte(a,prefix)==byte(b,prefix))++prefix;
    }
    const auto ordinal=[&](const T &value) {
        long double result=0;
        for(size_t i=0;i<8;++i)result=result*257+(prefix+i<length(value)?unsigned(byte(value,prefix+i))+1:0);
        return result;
    };
    const long double l=valid?ordinal(low.at<T>(0)):0,h=valid?ordinal(high.at<T>(0)):0;
    assign_batch(key,count,buckets,descending,nulls_first,output,[&](d::idx_t row) {
        return valid && h>l?(ordinal(key.at<T>(row))-l)/(h-l):0;
    });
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
void route_native_range_batch(d::DataChunk &input,size_t column,size_t bounds,uint32_t buckets,
                             bool descending,bool nulls_first,d::Vector &partitions) {
    if(!buckets || buckets>4096 || column>=input.ColumnCount() || bounds+1>=input.ColumnCount() ||
        !native_range_type(input.data[column].GetType()) ||
        input.data[column].GetType()!=input.data[bounds].GetType() ||
        input.data[column].GetType()!=input.data[bounds+1].GetType() || partitions.GetType()!=d::LogicalType::BIGINT)
        throw std::invalid_argument("invalid Range routing batch");
    const auto count=input.size();if(!count)return;
    BatchView key(input.data[column],count),low(input.data[bounds],count),high(input.data[bounds+1],count);
    partitions.SetVectorType(d::VectorType::FLAT_VECTOR);
    auto output=d::FlatVector::GetDataMutable<int64_t>(partitions);
    d::FlatVector::ValidityMutable(partitions).SetAllValid(count);
    const auto &type=input.data[column].GetType();
    if(type.id()==d::LogicalTypeId::VARCHAR || type.id()==d::LogicalTypeId::BLOB) {
        route_bytes<d::string_t>(key,low,high,count,buckets,descending,nulls_first,output,
            [](const d::string_t &v){return v.GetSize();},
            [](const d::string_t &v,size_t i){return static_cast<uint8_t>(v.GetData()[i]);});
        return;
    }
    if(type.id()==d::LogicalTypeId::UUID) {
        route_bytes<d::hugeint_t>(key,low,high,count,buckets,descending,nulls_first,output,
            [](const d::hugeint_t &){return size_t(16);},uuid_byte);
        return;
    }
    // Preserve the existing numeric router's DOUBLE conversion for ordinary
    // numeric/DECIMAL keys, but read native typed buffers without Value casts.
    const auto scale=type.id()==d::LogicalTypeId::DECIMAL?
        std::pow(10.0,d::DecimalType::GetScale(type)):1.0;
    const auto number=[&](auto value)->long double{return numeric_double(value)/scale;};
    if(type.id()==d::LogicalTypeId::DATE) {
        route_numbers<d::date_t>(key,low,high,count,buckets,descending,nulls_first,output,
            [](d::date_t v)->long double{return v.days;});return;
    }
    if(type.id()==d::LogicalTypeId::TIME) {
        route_numbers<d::dtime_t>(key,low,high,count,buckets,descending,nulls_first,output,
            [](d::dtime_t v)->long double{return v.value;});return;
    }
    if(type.id()==d::LogicalTypeId::TIMESTAMP || type.id()==d::LogicalTypeId::TIMESTAMP_TZ) {
        route_numbers<d::timestamp_t>(key,low,high,count,buckets,descending,nulls_first,output,
            [](d::timestamp_t v)->long double{return v.value;});return;
    }
#define CSPARK_RANGE_NUMBER(ID, TYPE) case d::PhysicalType::ID: \
    route_numbers<TYPE>(key,low,high,count,buckets,descending,nulls_first,output,number);return
    switch(type.InternalType()) {
    CSPARK_RANGE_NUMBER(BOOL,bool);
    CSPARK_RANGE_NUMBER(INT8,int8_t); CSPARK_RANGE_NUMBER(INT16,int16_t);
    CSPARK_RANGE_NUMBER(INT32,int32_t); CSPARK_RANGE_NUMBER(INT64,int64_t);
    CSPARK_RANGE_NUMBER(UINT8,uint8_t); CSPARK_RANGE_NUMBER(UINT16,uint16_t);
    CSPARK_RANGE_NUMBER(UINT32,uint32_t); CSPARK_RANGE_NUMBER(UINT64,uint64_t);
    CSPARK_RANGE_NUMBER(INT128,d::hugeint_t);
    CSPARK_RANGE_NUMBER(FLOAT,float); CSPARK_RANGE_NUMBER(DOUBLE,double);
    default:throw std::invalid_argument("unsupported Range routing vector");
    }
#undef CSPARK_RANGE_NUMBER
}
} // namespace cspark
