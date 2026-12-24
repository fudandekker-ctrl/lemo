#pragma once
#include "lemo/common/table_types.hpp"
#include "lemo/plan/native_query.hpp"
#include <stdexcept>

namespace lemo {
// Finite decimal metadata preserves literal scale (including trailing zeroes).
inline void validate_native_analysis_numeric(const std::string &value) {
    if(value.empty())return; // Typed NULL.
    size_t begin=value[0]=='-'?1:0;auto dot=value.find('.',begin);auto end=dot==std::string::npos?value.size():dot;
    if(begin>=end || (dot!=std::string::npos && dot+1==value.size()))throw std::invalid_argument("invalid analysis numeric literal");
    for(size_t i=begin;i<value.size();++i)if(i!=dot && (value[i]<'0' || value[i]>'9'))throw std::invalid_argument("analysis numeric literal must be finite decimal text");
    if(end-begin>1 && value[begin]=='0')throw std::invalid_argument("noncanonical analysis numeric integer");
    auto integer_digits=(end-begin==1 && value[begin]=='0')?0:end-begin;
    auto scale=dot==std::string::npos?0:value.size()-dot-1;
    if(integer_digits+scale>38 || scale>38)throw std::invalid_argument("analysis numeric literal exceeds exact DECIMAL domain");
}
// Metadata-only request. Its distinct wire magic is never an executable plan.
struct NativeAnalysisRequest {
    NativeQuery query;
};
struct NativeInferredType {
    uint32_t id = 0;
    std::string kernel_type;
    std::optional<LogicalType> public_type;
};
struct NativeAnalyzedField {
    std::string name;
    NativeInferredType type;
};
struct NativeAnalysisResult {
    std::vector<NativeAnalyzedField> fields;
    std::vector<NativeInferredType> expressions;
};
void validate_native_analysis(const NativeAnalysisRequest &);
std::string encode_native_analysis(const NativeAnalysisRequest &);
NativeAnalysisRequest decode_native_analysis(const std::string &);
void validate_native_analysis_result(const NativeAnalysisResult &);
std::string encode_native_analysis_result(const NativeAnalysisResult &);
NativeAnalysisResult decode_native_analysis_result(const std::string &);
} // namespace lemo
