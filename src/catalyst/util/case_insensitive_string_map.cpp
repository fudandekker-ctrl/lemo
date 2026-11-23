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
#include "cspark/catalyst/util/case_insensitive_string_map.hpp"
#include <algorithm>
#include <charconv>
namespace cspark::catalyst {
std::string CaseInsensitiveStringMap::lower_key(std::string key) {
    for (auto &c : key) {
        if (static_cast<unsigned char>(c)>127) throw UnsupportedMetadataOperation("Locale.ROOT non-ASCII option key folding");
        if (c>='A' && c<='Z') c=static_cast<char>(c-'A'+'a');
    }
    return key;
}
CaseInsensitiveStringMap::CaseInsensitiveStringMap(Map original) : original_(std::move(original)) {
    for (const auto &[key,value] : original_) delegate_.insert_or_assign(lower_key(key),value);
}
bool CaseInsensitiveStringMap::contains_key(const std::string &key) const { return delegate_.count(lower_key(key)); }
bool CaseInsensitiveStringMap::contains_value(const std::string &value) const {
    return std::any_of(delegate_.begin(),delegate_.end(),[&](const auto &entry) { return entry.second==value; });
}
std::optional<std::string> CaseInsensitiveStringMap::get(const std::string &key) const {
    const auto found=delegate_.find(lower_key(key));
    return found==delegate_.end()?std::optional<std::string>{}:found->second;
}
std::vector<std::string> CaseInsensitiveStringMap::key_set() const {
    std::vector<std::string> result;for (const auto &[key,value]:delegate_) result.push_back(key);return result;
}
std::vector<std::string> CaseInsensitiveStringMap::values() const {
    std::vector<std::string> result;for (const auto &[key,value]:delegate_) result.push_back(value);return result;
}
bool CaseInsensitiveStringMap::get_boolean(const std::string &key,bool fallback) const {
    const auto value=get(key);if (!value) return fallback;
    // Restrict unsupported Unicode folds rather than pretending ASCII lowering is Locale.ROOT.
    const auto lower=lower_key(*value);
    if (lower=="true") return true;if (lower=="false") return false;
    throw std::invalid_argument("Invalid boolean option: " + *value);
}
namespace {
template<class T> T number(const std::optional<std::string> &value,T fallback) {
    if (!value) return fallback;
    const auto &text=*value;size_t start=!text.empty() && text[0]=='+'?1:0;
    if (start && start<text.size() && (text[start]=='+' || text[start]=='-')) throw std::invalid_argument("Invalid integer option: "+text);
    T result{};const auto parsed=std::from_chars(text.data()+start,text.data()+text.size(),result);
    if (parsed.ec!=std::errc{} || parsed.ptr!=text.data()+text.size() || start==text.size()) throw std::invalid_argument("Invalid integer option: "+text);
    return result;
}
}
int32_t CaseInsensitiveStringMap::get_int(const std::string &key,int32_t fallback) const { return number(get(key),fallback); }
int64_t CaseInsensitiveStringMap::get_long(const std::string &key,int64_t fallback) const { return number(get(key),fallback); }
double CaseInsensitiveStringMap::get_double(const std::string &key,double fallback) const {
    if (!get(key)) return fallback;
    throw UnsupportedMetadataOperation("Java Double.parseDouble option grammar");
}
size_t CaseInsensitiveStringMap::hash_code() const {
    size_t result=0;for (const auto &[key,value]:delegate_) result^=std::hash<std::string>{}(key) ^ (std::hash<std::string>{}(value)<<1);return result;
}
} // namespace cspark::catalyst
