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
#include "cspark/catalyst/analysis/resolver/name_target.hpp"
#include "cspark/catalyst/analysis/analysis_exception.hpp"
#include "cspark/catalyst/analysis/name_resolution_error.hpp"
#include "cspark/catalyst/util/string_utils.hpp"
#include <algorithm>
#include <codecvt>
#include <locale>
namespace cspark::catalyst {
namespace {
using Parts=std::vector<std::string>;
std::u16string utf16(const std::string &s) { return std::wstring_convert<std::codecvt_utf8_utf16<char16_t>,char16_t>{}.from_bytes(s); }

std::string sql_id(Parts parts) {
    if (parts.size()>1 && parts.front()=="__auto_generated_subquery_name") parts.erase(parts.begin());
    return quote_resolution_name(parts);
}

}
Expression::Ptr NameTarget::pick_candidate(const UnresolvedAttribute &unresolved) const {
    if (candidates.empty()) {
        std::vector<Parts> names;for (const auto &a:output) { auto parts=a->qualifier();parts.push_back(a->name());names.push_back(std::move(parts)); }
        const auto suggestions=StringUtils::order_suggested_identifiers_by_similarity(unresolved.name(),names);
        std::map<std::string,std::string> parameters{{"objectName",sql_id(unresolved.name_parts())}};
        if (!suggestions.empty()) {
            std::string proposal;for (size_t i=0;i<std::min(size_t(5),suggestions.size());++i) { if (i) proposal+=", ";proposal+=sql_id(AttributeNameParser::parse_attribute_name(suggestions[i])); }
            parameters.emplace("proposal",proposal);
        }
        throw AnalysisException(suggestions.empty()?"UNRESOLVED_COLUMN.WITHOUT_SUGGESTION":"UNRESOLVED_COLUMN.WITH_SUGGESTION","42703",parameters,Origin{},"Unresolved column: "+unresolved.name());
    }
    if (candidates.size()>1) {
        std::vector<std::string> names;
        for (const auto &e:candidates) if (const auto a=CurrentAccess::get().cast<const AttributeReference>(e)) { auto parts=a->qualifier();parts.push_back(a->name());names.push_back(sql_id(std::move(parts))); }
        std::sort(names.begin(),names.end(),[](const auto &a,const auto &b) { return utf16(a)<utf16(b); });
        std::string joined="[";for (size_t i=0;i<names.size();++i) { if (i) joined+=", ";joined+=names[i]; }joined+=']';
        throw AnalysisException("AMBIGUOUS_REFERENCE","42704",{{"name",sql_id(unresolved.name_parts())},{"referenceNames",joined}},Origin{},"Ambiguous reference: "+unresolved.name());
    }
    return candidates.front();
}
bool NameTarget::operator==(const NameTarget &other) const {
    if (alias_name!=other.alias_name || candidates.size()!=other.candidates.size() || output.size()!=other.output.size() || lateral_attribute_reference.has_value()!=other.lateral_attribute_reference.has_value()) return false;
    if (lateral_attribute_reference && !(*lateral_attribute_reference)->fast_equals(**other.lateral_attribute_reference)) return false;
    for (size_t i=0;i<candidates.size();++i) if (!candidates[i]->fast_equals(*other.candidates[i])) return false;
    for (size_t i=0;i<output.size();++i) if (!output[i]->fast_equals(*other.output[i])) return false;
    return true;
}
} // namespace cspark::catalyst
