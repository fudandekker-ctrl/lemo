#pragma once
#include <string>
#include <stdexcept>
namespace cspark {
// A narrow RANGE metadata value, never SQL text or a public NUMERIC parameter contract.
inline std::string canonical_native_range_numeric(std::string value) {
    if(value.empty())return value;
    bool negative=value[0]=='-';size_t begin=negative?1:0;
    if(begin==value.size())throw std::invalid_argument("invalid RANGE numeric lexeme");
    auto dot=value.find('.',begin);auto end=dot==std::string::npos?value.size():dot;
    if(end==begin || (dot!=std::string::npos && dot+1==value.size()))throw std::invalid_argument("invalid RANGE numeric lexeme");
    for(size_t i=begin;i<value.size();++i)if(i!=dot && (value[i]<'0' || value[i]>'9'))throw std::invalid_argument("RANGE numeric requires finite decimal lexeme");
    auto integer=value.substr(begin,end-begin);auto fraction=dot==std::string::npos?std::string{}:value.substr(dot+1);
    auto first=integer.find_first_not_of('0');integer=first==std::string::npos?"0":integer.substr(first);
    while(!fraction.empty() && fraction.back()=='0')fraction.pop_back();
    const auto digits=(integer=="0"?0:integer.size())+fraction.size();
    if(digits>38 || fraction.size()>38)throw std::invalid_argument("RANGE numeric exceeds exact DECIMAL(38) domain");
    if(integer=="0" && fraction.empty())negative=false;
    return (negative?"-":"")+integer+(fraction.empty()?"":"."+fraction);
}
} // namespace cspark
