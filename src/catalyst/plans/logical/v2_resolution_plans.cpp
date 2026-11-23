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
#include "cspark/catalyst/plans/logical/v2_resolution_plans.hpp"
namespace cspark::catalyst {
namespace {
std::string parts_json(const std::vector<std::string> &parts) {
    std::string result = "["; for (const auto &part : parts) { if (result.size() > 1) result += ','; result += AnyTreeNode::quote_json(part); } return result + ']';
}
size_t parts_hash(const std::vector<std::string> &parts, size_t seed = 0) {
    for (const auto &part : parts) seed ^= std::hash<std::string>{}(part) + 0x9e3779b9 + (seed << 6) + (seed >> 2); return seed;
}
void leaf_fields(bool empty) { if (!empty) throw std::invalid_argument("catalog leaf has no children/expressions"); }
}
std::string UnresolvedNamespace::arg_string(size_t) const { return parts_json(identifier_) + ", " + (fetch_ ? "true" : "false"); }
std::string UnresolvedNamespace::code_arguments() const { return arg_string(25); }
UnresolvedNamespace::JsonFields UnresolvedNamespace::json_fields() const { return {{"multipartIdentifier", parts_json(identifier_)}, {"fetchMetadata", fetch_ ? "true" : "false"}}; }
LogicalPlan::Ptr UnresolvedNamespace::copy_with_expressions(Expressions e) const { leaf_fields(e.empty()); return std::make_shared<UnresolvedNamespace>(identifier_, fetch_); }
LogicalPlan::Ptr UnresolvedNamespace::copy_with_children(Children c) const { leaf_fields(c.empty()); return std::make_shared<UnresolvedNamespace>(identifier_, fetch_); }
bool UnresolvedNamespace::same_parameters(const LogicalPlan &p) const { const auto &other = static_cast<const UnresolvedNamespace &>(p); return identifier_ == other.identifier_ && fetch_ == other.fetch_; }
size_t UnresolvedNamespace::parameter_hash() const { return parts_hash(identifier_, size_t(fetch_)); }
std::string UnresolvedIdentifier::arg_string(size_t) const { return parts_json(parts_) + ", " + (allow_temp_ ? "true" : "false"); }
std::string UnresolvedIdentifier::code_arguments() const { return arg_string(25); }
UnresolvedIdentifier::JsonFields UnresolvedIdentifier::json_fields() const { return {{"nameParts", parts_json(parts_)}, {"allowTemp", allow_temp_ ? "true" : "false"}}; }
LogicalPlan::Ptr UnresolvedIdentifier::copy_with_expressions(Expressions e) const { leaf_fields(e.empty()); return std::make_shared<UnresolvedIdentifier>(parts_, allow_temp_); }
LogicalPlan::Ptr UnresolvedIdentifier::copy_with_children(Children c) const { leaf_fields(c.empty()); return std::make_shared<UnresolvedIdentifier>(parts_, allow_temp_); }
bool UnresolvedIdentifier::same_parameters(const LogicalPlan &p) const { const auto &other = static_cast<const UnresolvedIdentifier &>(p); return parts_ == other.parts_ && allow_temp_ == other.allow_temp_; }
size_t UnresolvedIdentifier::parameter_hash() const { return parts_hash(parts_, size_t(allow_temp_)); }
const std::shared_ptr<const CurrentNamespace> &CurrentNamespace::instance() { static const std::shared_ptr<const CurrentNamespace> value(new CurrentNamespace()); return value; }
LogicalPlan::Ptr CurrentNamespace::copy_with_expressions(Expressions e) const { leaf_fields(e.empty()); return instance(); }
LogicalPlan::Ptr CurrentNamespace::copy_with_children(Children c) const { leaf_fields(c.empty()); return instance(); }
ResolvedNamespace::ResolvedNamespace(std::shared_ptr<CatalogPlugin> catalog, std::vector<std::string> ns, Properties metadata)
    : catalog_(std::move(catalog)), namespace_(std::move(ns)), metadata_(std::move(metadata)) { if (!catalog_) throw std::invalid_argument("null namespace catalog"); }
std::string ResolvedNamespace::arg_string(size_t) const { return catalog_->name() + ", " + parts_json(namespace_); }
std::string ResolvedNamespace::code_arguments() const { return arg_string(25); }
ResolvedNamespace::JsonFields ResolvedNamespace::json_fields() const {
    std::string metadata = "{"; for (const auto &entry : metadata_) { if (metadata.size() > 1) metadata += ','; metadata += quote_json(entry.first) + ':' + quote_json(entry.second); }
    return {{"catalog", quote_json(catalog_->name())}, {"namespace", parts_json(namespace_)}, {"metadata", metadata + '}'}};
}
LogicalPlan::Ptr ResolvedNamespace::copy_with_expressions(Expressions e) const { leaf_fields(e.empty()); return std::make_shared<ResolvedNamespace>(catalog_, namespace_, metadata_); }
LogicalPlan::Ptr ResolvedNamespace::copy_with_children(Children c) const { leaf_fields(c.empty()); return std::make_shared<ResolvedNamespace>(catalog_, namespace_, metadata_); }
bool ResolvedNamespace::same_parameters(const LogicalPlan &p) const { const auto &other = static_cast<const ResolvedNamespace &>(p); return catalog_ == other.catalog_ && namespace_ == other.namespace_ && metadata_ == other.metadata_; }
size_t ResolvedNamespace::parameter_hash() const {
    size_t result = parts_hash(namespace_, std::hash<const CatalogPlugin *>{}(catalog_.get()));
    for (const auto &entry : metadata_) result ^= std::hash<std::string>{}(entry.first) + std::hash<std::string>{}(entry.second) + (result << 6) + (result >> 2); return result;
}
ResolvedIdentifier::ResolvedIdentifier(std::shared_ptr<CatalogPlugin> catalog, std::shared_ptr<const Identifier> identifier)
    : catalog_(std::move(catalog)), identifier_(std::move(identifier)) { if (!catalog_ || !identifier_) throw std::invalid_argument("null resolved identifier dependency"); }
std::string ResolvedIdentifier::arg_string(size_t) const { return catalog_->name() + ", " + identifier_->to_string(); }
std::string ResolvedIdentifier::code_arguments() const { return arg_string(25); }
ResolvedIdentifier::JsonFields ResolvedIdentifier::json_fields() const { return {{"catalog", quote_json(catalog_->name())}, {"identifier", quote_json(identifier_->to_string())}}; }
LogicalPlan::Ptr ResolvedIdentifier::copy_with_expressions(Expressions e) const { leaf_fields(e.empty()); return std::make_shared<ResolvedIdentifier>(catalog_, identifier_); }
LogicalPlan::Ptr ResolvedIdentifier::copy_with_children(Children c) const { leaf_fields(c.empty()); return std::make_shared<ResolvedIdentifier>(catalog_, identifier_); }
bool ResolvedIdentifier::same_parameters(const LogicalPlan &p) const { const auto &other = static_cast<const ResolvedIdentifier &>(p); return catalog_ == other.catalog_ && identifier_->equals(*other.identifier_); }
size_t ResolvedIdentifier::parameter_hash() const { return std::hash<const CatalogPlugin *>{}(catalog_.get()) ^ identifier_->hash_code(); }
const std::shared_ptr<FakeSystemCatalog> &FakeSystemCatalog::instance() { static const std::shared_ptr<FakeSystemCatalog> value(new FakeSystemCatalog()); return value; }
std::string UnresolvedFunctionName::arg_string(size_t) const {
    return parts_json(identifier_)+", "+command_+", "+(persistent_?"true":"false");
}
LogicalPlan::JsonFields UnresolvedFunctionName::json_fields() const {
    return {{"multipartIdentifier",parts_json(identifier_)},{"commandName",quote_json(command_)},
        {"requirePersistent",persistent_?"true":"false"},{"funcTypeMismatchHint",mismatch_hint_?quote_json(*mismatch_hint_):"null"},
        {"possibleQualifiedName",qualified_name_?parts_json(*qualified_name_):"null"}};
}
LogicalPlan::Ptr UnresolvedFunctionName::copy_with_expressions(Expressions e) const {
    leaf_fields(e.empty());return std::make_shared<UnresolvedFunctionName>(identifier_,command_,persistent_,mismatch_hint_,qualified_name_);
}
LogicalPlan::Ptr UnresolvedFunctionName::copy_with_children(Children c) const {
    leaf_fields(c.empty());return std::make_shared<UnresolvedFunctionName>(identifier_,command_,persistent_,mismatch_hint_,qualified_name_);
}
bool UnresolvedFunctionName::same_parameters(const LogicalPlan &p) const {
    const auto &other=static_cast<const UnresolvedFunctionName &>(p);
    return identifier_==other.identifier_&&command_==other.command_&&persistent_==other.persistent_&&mismatch_hint_==other.mismatch_hint_&&qualified_name_==other.qualified_name_;
}
size_t UnresolvedFunctionName::parameter_hash() const {
    auto hash=parts_hash(identifier_,std::hash<std::string>{}(command_)^size_t(persistent_));
    if(mismatch_hint_)hash^=std::hash<std::string>{}(*mismatch_hint_)+1;
    if(qualified_name_)hash^=parts_hash(*qualified_name_,1);
    return hash;
}
} // namespace cspark::catalyst
