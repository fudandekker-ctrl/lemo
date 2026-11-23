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
#include "cspark/catalyst/util/string_utils.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include "cspark/catalyst/util/attribute_name_parser.hpp"
#include <algorithm>
#include <codecvt>
#include <locale>
#include <set>
#include <numeric>
namespace cspark::catalyst {
namespace {
using Parts=std::vector<std::string>;
std::u16string utf16(const std::string &s) { return std::wstring_convert<std::codecvt_utf8_utf16<char16_t>,char16_t>{}.from_bytes(s); }
size_t distance(const std::u16string &a,const std::u16string &b) {
    std::vector<size_t> previous(b.size()+1),current(b.size()+1);std::iota(previous.begin(),previous.end(),0);
    for (size_t i=1;i<=a.size();++i) {
        current[0]=i;for (size_t j=1;j<=b.size();++j) current[j]=std::min({previous[j]+1,current[j-1]+1,previous[j-1]+(a[i-1]!=b[j-1])});
        previous.swap(current);
    }
    return previous.back();
}
}
std::vector<std::string> StringUtils::order_suggested_identifiers_by_similarity(const std::string &base,const std::vector<Parts> &candidates) {
    const auto base_parts=AttributeNameParser::parse_attribute_name(base);
    const auto same_prefix=[&](size_t suffix) {
        std::set<Parts> prefixes;for (const auto &parts:candidates) prefixes.emplace(parts.begin(),parts.end()-std::min(suffix,parts.size()));
        return prefixes.size()==1;
    };
    const size_t suffix=base_parts.size()==1 && same_prefix(1)?1:base_parts.size()<=2 && same_prefix(2)?2:0;
    std::vector<std::pair<std::string,size_t>> ranked;const auto needle=utf16(base);
    for (const auto &parts:candidates) {
        const Parts stripped=suffix?Parts(parts.end()-std::min(suffix,parts.size()),parts.end()):parts;
        auto quoted=quote_resolution_name(stripped);ranked.emplace_back(quoted,distance(utf16(quoted),needle));
    }
    std::stable_sort(ranked.begin(),ranked.end(),[](const auto &a,const auto &b) { return a.second<b.second; });
    std::vector<std::string> result;for (const auto &entry:ranked) result.push_back(entry.first);return result;
}
} // namespace cspark::catalyst
