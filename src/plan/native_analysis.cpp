#include "cspark/plan/native_analysis.hpp"
#include "cspark/common/wire_text.hpp"
#include <sstream>
#include <iomanip>

namespace cspark {
namespace {
void require(bool value,const char *message){if(!value)throw std::invalid_argument(std::string("native analysis: ")+message);}
void text(const std::string &value,size_t limit,bool empty=false){
    require((empty || !value.empty()) && value.size()<=limit && value.find('\0')==std::string::npos,"invalid text");
    for(unsigned char c:value)require(c>=32 && c!=127,"control character in text");
}
void inferred(const NativeInferredType &type){
    text(type.kernel_type,4096);
    if(type.public_type){const auto expected=type_sql(*type.public_type);require(type.public_type->kind==TypeKind::Decimal || (!type.public_type->precision && !type.public_type->scale),"unexpected public type modifiers");
        require(type.kernel_type==expected || (type.public_type->kind==TypeKind::TimestampTz && type.kernel_type=="TIMESTAMP WITH TIME ZONE"),"public type differs from kernel type");}
}
void write_type(std::ostream &out,const NativeInferredType &type){
    out<<type.id<<' '<<std::quoted(type.kernel_type)<<' '<<bool(type.public_type);
    if(type.public_type)out<<' '<<unsigned(type.public_type->kind)<<' '<<type.public_type->precision<<' '<<type.public_type->scale;
    out<<'\n';
}
struct Reader {
    std::istringstream in;
    explicit Reader(const std::string &wire):in(wire){require(wire.size()<=512*1024 && wire.find('\0')==std::string::npos,"wire limit/NUL");}
    std::string token(){std::string value;require(bool(in>>value),"truncated input");return value;}
    void tag(const char *value){require(token()==value,"unexpected field");}
    uint32_t number(uint32_t max=UINT32_MAX){return wire_text::integer(token(),max);}
    std::string quoted(size_t limit){auto value=wire_text::quoted(in);require(value.size()<=limit && value.find('\0')==std::string::npos,"text limit/NUL");return value;}
    NativeInferredType type(){NativeInferredType value;value.id=number();value.kernel_type=quoted(4096);if(number(1)){DataType type{static_cast<TypeKind>(number(unsigned(TypeKind::Last))),number(38),number(38)};value.public_type=type;}return value;}
};
}
void validate_native_analysis(const NativeAnalysisRequest &request){
    require(request.query.native_analysis_only && request.query.native_query && (request.query.native_query_version==18 || request.query.native_query_version==19 || request.query.native_query_version==20 || request.query.native_query_version==21 || request.query.native_query_version==22 || request.query.native_query_version==23),"expected analysis-only v18 through v23 template");
    validate_native_composition(request.query);
}
std::string encode_native_analysis(const NativeAnalysisRequest &request){
    validate_native_analysis(request);std::ostringstream out;out<<"CSPARK_NATIVE_ANALYSIS 1 "<<std::quoted(encode_native_composition(request.query));auto result=out.str();require(result.size()<=512*1024,"request wire limit");return result;
}
NativeAnalysisRequest decode_native_analysis(const std::string &wire){
    Reader reader(wire);reader.tag("CSPARK_NATIVE_ANALYSIS");require(reader.number(1)==1,"unsupported request version");auto payload=reader.quoted(512*1024);wire_text::finish(reader.in);
    NativeAnalysisRequest request{decode_native_composition(payload,true)};validate_native_analysis(request);return request;
}
void validate_native_analysis_result(const NativeAnalysisResult &result){
    require(!result.fields.empty() && result.fields.size()<=10000 && result.expressions.size()<=100000,"result dimensions");
    for(const auto &field:result.fields){text(field.name,16384);require(!field.type.id,"result field must not carry observer identity");inferred(field.type);}
    uint32_t previous=0;for(const auto &type:result.expressions){require(type.id>previous,"observer result IDs must be sorted and unique");previous=type.id;inferred(type);}
}
std::string encode_native_analysis_result(const NativeAnalysisResult &result){
    validate_native_analysis_result(result);std::ostringstream out;out<<"CSPARK_NATIVE_ANALYSIS_RESULT 1\nfields "<<result.fields.size()<<'\n';
    for(const auto &field:result.fields){out<<"field "<<std::quoted(field.name)<<' ';write_type(out,field.type);}
    out<<"expressions "<<result.expressions.size()<<'\n';for(const auto &type:result.expressions){out<<"expression ";write_type(out,type);}out<<"end\n";auto wire=out.str();require(wire.size()<=512*1024,"result wire limit");return wire;
}
NativeAnalysisResult decode_native_analysis_result(const std::string &wire){
    require(wire.size()<=512*1024,"result wire limit");Reader reader(wire);reader.tag("CSPARK_NATIVE_ANALYSIS_RESULT");require(reader.number(1)==1,"unsupported result version");reader.tag("fields");auto count=reader.number(10000);NativeAnalysisResult result;
    for(uint32_t i=0;i<count;++i){reader.tag("field");auto name=reader.quoted(16384);result.fields.push_back({std::move(name),reader.type()});}
    reader.tag("expressions");count=reader.number(100000);for(uint32_t i=0;i<count;++i){reader.tag("expression");result.expressions.push_back(reader.type());}reader.tag("end");wire_text::finish(reader.in);validate_native_analysis_result(result);return result;
}
} // namespace cspark
