#include "cspark/master/planning.hpp"
#include <iostream>
#include <stdexcept>
#include <limits>
using namespace cspark;
namespace {
void check(bool ok,const char *reason){if(!ok)throw std::runtime_error(reason);}
TableStatistics statistics(uint64_t bytes,uint64_t rows){TableStatistics value;value.data_bytes_known=true;value.rows_known=true;value.data_bytes=bytes;value.rows=rows;return value;}
NativeJoinFacts facts(){NativeJoinFacts value;value.buckets=4;value.sides={NativeJoinSideFacts{11,statistics(100,10),true},NativeJoinSideFacts{29,statistics(200,20),true}};return value;}
void selected(const NativeJoinFacts &value,uint32_t port){const auto result=select_native_join_build(value);check(result && result->build_port==port,"incorrect legal build side");check(result->reason.find("stored_bytes=")!=std::string::npos && result->reason.find("rows_upper=")!=std::string::npos,"policy decision omitted fixed statistics evidence");}
}
int main(){try{
    auto value=facts();selected(value,11);
    value.sides[0].statistics=statistics(300,30);selected(value,29);
    value.sides[0].statistics=statistics(200,19);selected(value,11);
    value.sides[0].statistics=statistics(200,20);selected(value,11); // Exact tie retains the first side.
    value.sides[0].build_allowed=false;selected(value,29);
    value.sides[1].build_allowed=false;check(!select_native_join_build(value),"illegal build side selected");
    value=facts();value.sides[0].statistics.reset();selected(value,29);
    value.sides[1].statistics->rows_known=false;check(!select_native_join_build(value),"unknown rows became a size proof");
    value=facts();value.sides[0].statistics->data_bytes_known=false;value.sides[1].statistics->data_bytes_known=false;
    check(!select_native_join_build(value),"unknown bytes became a size proof");
    value=facts();value.sides[1].build_allowed=false;value.buckets=8;
    value.sides[0].statistics=statistics(8ULL*1024*1024,100000);selected(value,11);
    ++value.sides[0].statistics->data_bytes;check(!select_native_join_build(value),"stored-byte boundary exceeded");
    value.sides[0].statistics=statistics(8ULL*1024*1024,100001);check(!select_native_join_build(value),"row bound exceeded");
    value.sides[0].statistics=statistics(8ULL*1024*1024,100000);value.buckets=9;
    check(!select_native_join_build(value),"transfer budget ignored");
    value.sides[0].statistics=statistics((64ULL*1024*1024)/9,100000);selected(value,11);
    ++value.sides[0].statistics->data_bytes;check(!select_native_join_build(value),"rounded transfer boundary exceeded");
    value.buckets=std::numeric_limits<uint32_t>::max();value.sides[0].statistics=statistics(0,0);selected(value,11);
    value.sides[0].statistics=statistics(std::numeric_limits<uint64_t>::max(),1);check(!select_native_join_build(value),"overflowing bytes selected");
    for(unsigned invalid=0;invalid<3;++invalid){value=facts();if(!invalid)value.buckets=0;else if(invalid==1)value.sides[0].port=0;else value.sides[1].port=value.sides[0].port;
        bool rejected=false;try{(void)select_native_join_build(value);}catch(const std::invalid_argument &){rejected=true;}check(rejected,"invalid policy dimensions accepted");}
    std::cout<<"PASS native fixed-source Join build policy\n";return 0;
}catch(const std::exception &error){std::cerr<<error.what()<<'\n';return 1;}}
