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
#include "lemo/catalyst/analysis/unresolved_relation.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
namespace lemo::catalyst {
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
UnresolvedRelation::GCArgs UnresolvedRelation::prepare(PlanningOwnerAccess &access,
        std::vector<std::string> identifier, CaseInsensitiveStringMap options, bool streaming) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    auto stored_options = qualify_native(std::make_unique<const CaseInsensitiveStringMap>(std::move(options)));
    return {std::move(origin), std::move(children),
        {std::move(identifier), std::move(stored_options), streaming}};
}
UnresolvedRelation::UnresolvedRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : UnresolvedLeafNode(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
std::string UnresolvedRelation::table_name() const {
    if (multipart_identifier().empty()) throw AnalysisException("_LEGACY_ERROR_TEMP_1186", "", {},
        CurrentOrigin::get(), "Empty multipart identifier: Multi-part identifier cannot be empty.");
    std::string result;for (const auto &part:multipart_identifier()) { if (!result.empty()) result+='.';result+=quoted(part); }return result;
}
PlanningBorrow<const UnresolvedRelation> UnresolvedRelation::require_write_privileges(const std::vector<TableWritePrivilege> &privileges) const {
    auto access = CurrentAccess::get();
    if (privileges.empty()) return access.cast<const UnresolvedRelation>(self());
    auto options=this->options().entries();std::string value;
    for (auto p:privileges) { if (!value.empty()) value+=',';value+=privilege_name(p); }
    options.insert_or_assign(required_write_privileges,value);
    return NodeFactory<UnresolvedRelation>::make(access, multipart_identifier(),CaseInsensitiveStringMap(std::move(options)),is_streaming());
}
PlanningBorrow<const UnresolvedRelation> UnresolvedRelation::clear_write_privileges() const {
    auto access = CurrentAccess::get();
    if (!this->options().contains_key(required_write_privileges)) return access.cast<const UnresolvedRelation>(self());
    auto options=this->options().entries();options.erase(required_write_privileges);
    return NodeFactory<UnresolvedRelation>::make(access, multipart_identifier(),CaseInsensitiveStringMap(std::move(options)),is_streaming());
}
LogicalPlan::Ptr UnresolvedRelation::copy_with_children(Children children) const {
    auto access = CurrentAccess::get();
    if (!children.empty()) throw std::invalid_argument("UnresolvedRelation is a leaf");
    return NodeFactory<UnresolvedRelation>::make(access, multipart_identifier(),this->options(),is_streaming());
}
LogicalPlan::Ptr UnresolvedRelation::copy_with_expressions(Expressions expressions) const {
    if (!expressions.empty()) throw std::invalid_argument("UnresolvedRelation has no expression fields");
    return copy_with_children({});
}
bool UnresolvedRelation::same_parameters(const LogicalPlan &p) const {
    const auto &other=static_cast<const UnresolvedRelation &>(p);
    return multipart_identifier()==other.multipart_identifier() && this->options()==other.options() && is_streaming()==other.is_streaming();
}
size_t UnresolvedRelation::parameter_hash() const {
    size_t result=this->options().hash_code() ^ std::hash<bool>{}(is_streaming());
    for (const auto &part:multipart_identifier()) result^=std::hash<std::string>{}(part) + (result<<6) + (result>>2);return result;
}
std::string UnresolvedRelation::code_arguments() const {
    const auto fields = json_fields();
    return fields[0].second + ',' + fields[1].second + ',' + fields[2].second;
}
UnresolvedRelation::JsonFields UnresolvedRelation::json_fields() const {
    std::string options="{";bool comma=false;for (const auto &[key,value]:this->options().entries()) { if (comma) options+=',';comma=true;options+=quote_json(key)+':'+quote_json(value); }
    std::string names="[";for (size_t i=0;i<multipart_identifier().size();++i) { if (i) names+=',';names+=quote_json(multipart_identifier()[i]); }
    return {{"multipartIdentifier",names+']'},{"options",options+'}'},{"isStreaming",is_streaming()?"true":"false"}};
}
} // namespace lemo::catalyst
