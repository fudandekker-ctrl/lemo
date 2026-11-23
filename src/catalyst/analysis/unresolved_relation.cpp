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
#include "cspark/catalyst/analysis/unresolved_relation.hpp"
namespace cspark::catalyst {
namespace {
std::string quoted(const std::string &part) {
    const auto alpha=[](char c) { return (c>='a' && c<='z') || (c>='A' && c<='Z') || c=='_'; };
    bool valid=!part.empty() && alpha(part.front());
    for (char c:part) valid &= alpha(c) || (c>='0' && c<='9');
    if (valid) return part;
    std::string result="`";for (char c:part) { result+=c;if (c=='`') result+=c; }return result+'`';
}
const char *privilege_name(TableWritePrivilege p) {
    switch (p) {
    case TableWritePrivilege::INSERT:return "INSERT";
    case TableWritePrivilege::UPDATE:return "UPDATE";
    case TableWritePrivilege::DELETE:return "DELETE";
    }
    throw std::invalid_argument("Unknown TableWritePrivilege");
}
}
UnresolvedRelation::UnresolvedRelation(std::vector<std::string> identifier,CaseInsensitiveStringMap options,bool streaming)
    :identifier_(std::move(identifier)),options_(std::move(options)),streaming_(streaming) {}
std::string UnresolvedRelation::table_name() const {
    if (identifier_.empty()) throw std::invalid_argument("Empty multipart identifier");
    std::string result;for (const auto &part:identifier_) { if (!result.empty()) result+='.';result+=quoted(part); }return result;
}
std::shared_ptr<const UnresolvedRelation> UnresolvedRelation::require_write_privileges(const std::vector<TableWritePrivilege> &privileges) const {
    if (privileges.empty()) return std::static_pointer_cast<const UnresolvedRelation>(self());
    auto options=options_.entries();std::string value;
    for (auto p:privileges) { if (!value.empty()) value+=',';value+=privilege_name(p); }
    options.insert_or_assign(required_write_privileges,value);
    return std::make_shared<UnresolvedRelation>(identifier_,CaseInsensitiveStringMap(std::move(options)),streaming_);
}
std::shared_ptr<const UnresolvedRelation> UnresolvedRelation::clear_write_privileges() const {
    if (!options_.contains_key(required_write_privileges)) return std::static_pointer_cast<const UnresolvedRelation>(self());
    auto options=options_.entries();options.erase(required_write_privileges);
    return std::make_shared<UnresolvedRelation>(identifier_,CaseInsensitiveStringMap(std::move(options)),streaming_);
}
LogicalPlan::Ptr UnresolvedRelation::copy_with_children(Children children) const {
    if (!children.empty()) throw std::invalid_argument("UnresolvedRelation is a leaf");
    return std::make_shared<UnresolvedRelation>(identifier_,options_,streaming_);
}
LogicalPlan::Ptr UnresolvedRelation::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("UnresolvedRelation has no expression fields");
    return copy_with_children({});
}
bool UnresolvedRelation::same_parameters(const LogicalPlan &p) const {
    const auto &other=static_cast<const UnresolvedRelation &>(p);
    return identifier_==other.identifier_ && options_==other.options_ && streaming_==other.streaming_;
}
size_t UnresolvedRelation::parameter_hash() const {
    size_t result=options_.hash_code() ^ std::hash<bool>{}(streaming_);
    for (const auto &part:identifier_) result^=std::hash<std::string>{}(part) + (result<<6) + (result>>2);return result;
}
UnresolvedRelation::JsonFields UnresolvedRelation::json_fields() const {
    std::string options="{";bool comma=false;for (const auto &[key,value]:options_.entries()) { if (comma) options+=',';comma=true;options+=quote_json(key)+':'+quote_json(value); }
    std::string names="[";for (size_t i=0;i<identifier_.size();++i) { if (i) names+=',';names+=quote_json(identifier_[i]); }
    return {{"multipartIdentifier",names+']'},{"options",options+'}'},{"isStreaming",streaming_?"true":"false"}};
}
} // namespace cspark::catalyst
