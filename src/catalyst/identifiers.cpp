/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "cspark/catalyst/identifiers.hpp"
namespace cspark::catalyst {
size_t AliasIdentifier::hash_code()const{size_t hash=std::hash<std::string>{}(name);for(const auto&p:qualifier)hash^=std::hash<std::string>{}(p)+0x9e3779b9+(hash<<6)+(hash>>2);return hash;}
std::string AliasIdentifier::to_string()const{
    auto quoted=[](const std::string &part){
        auto letter=[](unsigned char c){return(c>='a'&&c<='z')||(c>='A'&&c<='Z')||c=='_';};
        bool valid=!part.empty()&&letter(static_cast<unsigned char>(part.front()));for(unsigned char c:part)valid&=letter(c)||(c>='0'&&c<='9');
        if(valid)return part;std::string result="`";for(char c:part){result+=c;if(c=='`')result+=c;}return result+'`';
    };
    std::string result;for(const auto&p:qualifier)result+=quoted(p)+'.';return result+quoted(name);
}
} // namespace cspark::catalyst
