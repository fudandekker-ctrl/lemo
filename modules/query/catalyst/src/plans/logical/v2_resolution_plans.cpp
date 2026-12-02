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
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
#include "lemo/catalyst/plans/expression_fields.hpp"
namespace lemo::catalyst {
namespace {
std::string parts_json(const std::vector<std::string> &parts) {
    std::string result = "["; for (const auto &part : parts) { if (result.size() > 1) result += ','; result += AnyTreeNode::quote_json(part); } return result + ']';
}
size_t parts_hash(const std::vector<std::string> &parts, size_t seed = 0) {
    for (const auto &part : parts) seed ^= std::hash<std::string>{}(part) + 0x9e3779b9 + (seed << 6) + (seed >> 2); return seed;
}
void leaf_fields(bool empty) { if (!empty) throw std::invalid_argument("catalog leaf has no children/expressions"); }
}
std::string UnresolvedNamespace::arg_string(int32_t) const { return parts_json(multipart_identifier()) + ", " + (fetch_metadata() ? "true" : "false"); }
std::string UnresolvedNamespace::code_arguments() const { return arg_string(25); }
UnresolvedNamespace::JsonFields UnresolvedNamespace::json_fields() const { return {{"multipartIdentifier", parts_json(multipart_identifier())}, {"fetchMetadata", fetch_metadata() ? "true" : "false"}}; }
LogicalPlan::Ptr UnresolvedNamespace::copy_with_expressions(Expressions e) const { leaf_fields(e.empty()); auto access = CurrentAccess::get();return NodeFactory<UnresolvedNamespace>::make(access, multipart_identifier(), fetch_metadata()); }
LogicalPlan::Ptr UnresolvedNamespace::copy_with_children(Children c) const { leaf_fields(c.empty()); auto access = CurrentAccess::get();return NodeFactory<UnresolvedNamespace>::make(access, multipart_identifier(), fetch_metadata()); }
bool UnresolvedNamespace::same_parameters(const LogicalPlan &p) const { const auto &other = static_cast<const UnresolvedNamespace &>(p); return multipart_identifier() == other.multipart_identifier() && fetch_metadata() == other.fetch_metadata(); }
size_t UnresolvedNamespace::parameter_hash() const { return parts_hash(multipart_identifier(), size_t(fetch_metadata())); }
std::string UnresolvedIdentifier::arg_string(int32_t) const { return parts_json(name_parts()) + ", " + (allow_temp() ? "true" : "false"); }
std::string UnresolvedIdentifier::code_arguments() const { return arg_string(25); }
UnresolvedIdentifier::JsonFields UnresolvedIdentifier::json_fields() const { return {{"nameParts", parts_json(name_parts())}, {"allowTemp", allow_temp() ? "true" : "false"}}; }
LogicalPlan::Ptr UnresolvedIdentifier::copy_with_expressions(Expressions e) const { leaf_fields(e.empty()); auto access = CurrentAccess::get();return NodeFactory<UnresolvedIdentifier>::make(access, name_parts(), allow_temp()); }
LogicalPlan::Ptr UnresolvedIdentifier::copy_with_children(Children c) const { leaf_fields(c.empty()); auto access = CurrentAccess::get();return NodeFactory<UnresolvedIdentifier>::make(access, name_parts(), allow_temp()); }
bool UnresolvedIdentifier::same_parameters(const LogicalPlan &p) const { const auto &other = static_cast<const UnresolvedIdentifier &>(p); return name_parts() == other.name_parts() && allow_temp() == other.allow_temp(); }
size_t UnresolvedIdentifier::parameter_hash() const { return parts_hash(name_parts(), size_t(allow_temp())); }
PlanningBorrow<const CurrentNamespace> CurrentNamespace::instance() {
    auto access = CurrentAccess::get();
    return access.host_service<CurrentNamespace>("logical.current_namespace", [](PlanningOwnerAccess &current) {
        return NodeFactory<CurrentNamespace>::make(current);
    });
}
LogicalPlan::Ptr CurrentNamespace::copy_with_expressions(Expressions e) const { leaf_fields(e.empty()); return instance(); }
LogicalPlan::Ptr CurrentNamespace::copy_with_children(Children c) const { leaf_fields(c.empty()); return instance(); }
ResolvedNamespace::GCArgs ResolvedNamespace::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const CatalogPlugin> catalog, std::vector<std::string> name_space, Properties metadata) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    if (!catalog) throw std::invalid_argument("null namespace catalog");
    return {std::move(origin), std::move(children), {access.member(catalog), std::move(name_space), qualify_native(std::move(metadata))}};
}
ResolvedNamespace::ResolvedNamespace(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNodeWithoutStats(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
std::string ResolvedNamespace::arg_string(int32_t) const { return catalog()->name() + ", " + parts_json(name_space()); }
std::string ResolvedNamespace::code_arguments() const { return arg_string(25); }
ResolvedNamespace::JsonFields ResolvedNamespace::json_fields() const {
    std::string metadata_text = "{"; for (const auto &entry : metadata()) { if (metadata_text.size() > 1) metadata_text += ','; metadata_text += quote_json(entry.first) + ':' + quote_json(entry.second); }
    return {{"catalog", quote_json(catalog()->name())}, {"namespace", parts_json(name_space())}, {"metadata", metadata_text + '}'}};
}
LogicalPlan::Ptr ResolvedNamespace::copy_with_expressions(Expressions e) const { leaf_fields(e.empty()); auto access = CurrentAccess::get();return NodeFactory<ResolvedNamespace>::make(access, catalog(), name_space(), metadata()); }
LogicalPlan::Ptr ResolvedNamespace::copy_with_children(Children c) const { leaf_fields(c.empty()); auto access = CurrentAccess::get();return NodeFactory<ResolvedNamespace>::make(access, catalog(), name_space(), metadata()); }
bool ResolvedNamespace::same_parameters(const LogicalPlan &p) const { const auto &other = static_cast<const ResolvedNamespace &>(p); auto access = CurrentAccess::get(); return access.same_identity(catalog(), other.catalog()) && name_space() == other.name_space() && metadata() == other.metadata(); }
size_t ResolvedNamespace::parameter_hash() const {
    auto access = CurrentAccess::get();
    size_t result = parts_hash(name_space(), access.identity_hash(catalog()));
    for (const auto &entry : metadata()) result ^= std::hash<std::string>{}(entry.first) + std::hash<std::string>{}(entry.second) + (result << 6) + (result >> 2); return result;
}
ResolvedTable::GCArgs ResolvedTable::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const TableCatalog> catalog, std::shared_ptr<const Identifier> identifier,
        PlanningBorrow<const Table> table, Attributes attributes) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    // Native TableCatalog is a role; source TableCatalog is also a CatalogPlugin.
    if (!catalog || !access.cast<const CatalogPlugin>(catalog) || !identifier || !table)
        throw std::invalid_argument("null or incomplete ResolvedTable dependency");
    StoredOutput stored;
    for (auto attribute : attributes) {
        if (!attribute) throw std::invalid_argument("null ResolvedTable output attribute");
        stored.push_back(access.member(attribute));
    }
    return {std::move(origin), std::move(children), Fields(std::make_tuple(access.member(catalog),
        qualify_native(std::move(identifier)), access.member(table), std::move(stored)))};
}
LogicalPlan::Attributes ResolvedTable::output() const {
    auto access = CurrentAccess::get();
    std::vector<std::string> qualifier{access.cast<const CatalogPlugin>(catalog())->name()};
    const auto &name_space = identifier()->name_space();
    qualifier.insert(qualifier.end(), name_space.begin(), name_space.end());
    qualifier.push_back(identifier()->name());
    Attributes attributes;
    for (auto attribute : output_attributes()) attributes.push_back(attribute->with_qualifier(qualifier));
    return attributes;
}
std::string ResolvedTable::name() const {
    // CatalogV2Implicits.MultipartIdentifierHelper.quoted -> quoteIfNeeded.
    const auto quoted = [](const std::string &part) {
        const auto letter = [](unsigned char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z') || c == '_'; };
        bool valid = !part.empty() && letter(part[0]);
        for (unsigned char c : part) valid = valid && (letter(c) || (c >= '0' && c <= '9'));
        if (valid) return part;
        std::string result = "`";
        for (char c : part) { result += c; if (c == '`') result += c; }
        return result + '`';
    };
    auto result = quoted(CurrentAccess::get().cast<const CatalogPlugin>(catalog())->name());
    for (const auto &part : identifier()->name_space()) result += '.' + quoted(part);
    return result + '.' + quoted(identifier()->name());
}
std::string ResolvedTable::code_arguments() const {
    std::string attributes = "[";
    for (const auto &attribute : output_attributes()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->as_code(); }
    return quote_json(CurrentAccess::get().cast<const CatalogPlugin>(catalog())->name()) + ',' +
        "{\"namespace\":" + parts_json(identifier()->name_space()) + ",\"name\":" + quote_json(identifier()->name()) + "}," +
        quote_json(table()->name()) + ',' + attributes + ']';
}
ResolvedTable::JsonFields ResolvedTable::json_fields() const {
    std::string attributes = "[";
    for (const auto &attribute : output_attributes()) { if (attributes.size() > 1) attributes += ','; attributes += attribute->to_json(); }
    return {{"catalog", quote_json(CurrentAccess::get().cast<const CatalogPlugin>(catalog())->name())},
        {"identifier", "{\"namespace\":" + parts_json(identifier()->name_space()) + ",\"name\":" + quote_json(identifier()->name()) + '}'},
        {"table", quote_json(table()->name())}, {"outputAttributes", attributes + ']'}};
}
LogicalPlan::Ptr ResolvedTable::copy_with_children(Children children) const {
    leaf_fields(children.empty());
    auto access = CurrentAccess::get();
    return NodeFactory<ResolvedTable>::make(access, catalog(), identifier(), table(), output_attributes());
}
LogicalPlan::Ptr ResolvedTable::copy_with_expressions(Expressions expressions) const {
    ExpressionFieldRewriter rewrite(expressions);
    auto attributes = rewrite.rewrite(output_attributes());
    rewrite.require_consumed();
    auto access = CurrentAccess::get();
    return NodeFactory<ResolvedTable>::make(access, catalog(), identifier(), table(), std::move(attributes));
}
bool ResolvedTable::same_parameters(const LogicalPlan &plan) const {
    const auto &other = static_cast<const ResolvedTable &>(plan);
    auto access = CurrentAccess::get();
    if (!access.same_identity(catalog(), other.catalog()) || !identifier()->equals(*other.identifier()) ||
            !access.same_identity(table(), other.table())) return false;
    const auto ours = output_attributes(), theirs = other.output_attributes();
    if (ours.size() != theirs.size()) return false;
    for (size_t i = 0; i < ours.size(); ++i) if (!ours[i]->fast_equals(*theirs[i])) return false;
    return true;
}
size_t ResolvedTable::parameter_hash() const {
    auto access = CurrentAccess::get();
    size_t hash = access.identity_hash(catalog()) * 31 + identifier()->hash_code();
    hash = hash * 31 + access.identity_hash(table());
    for (auto attribute : output_attributes()) hash = hash * 31 + attribute->hash_code();
    return hash;
}
ResolvedIdentifier::GCArgs ResolvedIdentifier::prepare(PlanningOwnerAccess &access,
        PlanningBorrow<const CatalogPlugin> catalog, std::shared_ptr<const Identifier> identifier) {
    auto origin = capture_origin();
    auto children = LeafLike<LogicalPlan>::prepare_children(access, {});
    if (!catalog || !identifier) throw std::invalid_argument("null resolved identifier dependency");
    return {std::move(origin), std::move(children), {access.member(catalog), qualify_native(std::move(identifier))}};
}
ResolvedIdentifier::ResolvedIdentifier(PlanningOwnerAccess &access, GCArgs &&args) noexcept
    : LeafNodeWithoutStats(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
std::string ResolvedIdentifier::arg_string(int32_t) const { return catalog()->name() + ", " + identifier()->to_string(); }
std::string ResolvedIdentifier::code_arguments() const { return arg_string(25); }
ResolvedIdentifier::JsonFields ResolvedIdentifier::json_fields() const { return {{"catalog", quote_json(catalog()->name())}, {"identifier", quote_json(identifier()->to_string())}}; }
LogicalPlan::Ptr ResolvedIdentifier::copy_with_expressions(Expressions e) const { leaf_fields(e.empty()); auto access = CurrentAccess::get();return NodeFactory<ResolvedIdentifier>::make(access, catalog(), identifier()); }
LogicalPlan::Ptr ResolvedIdentifier::copy_with_children(Children c) const { leaf_fields(c.empty()); auto access = CurrentAccess::get();return NodeFactory<ResolvedIdentifier>::make(access, catalog(), identifier()); }
bool ResolvedIdentifier::same_parameters(const LogicalPlan &p) const { const auto &other = static_cast<const ResolvedIdentifier &>(p); auto access = CurrentAccess::get(); return access.same_identity(catalog(), other.catalog()) && identifier()->equals(*other.identifier()); }
size_t ResolvedIdentifier::parameter_hash() const { auto access = CurrentAccess::get(); return access.identity_hash(catalog()) ^ identifier()->hash_code(); }
PlanningBorrow<const FakeSystemCatalog> FakeSystemCatalog::instance() {
    auto access = CurrentAccess::get();
    return access.host_service<FakeSystemCatalog>("catalog.fake_system", [](PlanningOwnerAccess &current) {
        return NodeFactory<FakeSystemCatalog>::make(current);
    });
}
std::string UnresolvedFunctionName::arg_string(int32_t) const {
    return parts_json(multipart_identifier())+", "+command_name()+", "+(require_persistent()?"true":"false");
}
LogicalPlan::JsonFields UnresolvedFunctionName::json_fields() const {
    return {{"multipartIdentifier",parts_json(multipart_identifier())},{"commandName",quote_json(command_name())},
        {"requirePersistent",require_persistent()?"true":"false"},{"funcTypeMismatchHint",func_type_mismatch_hint()?quote_json(*func_type_mismatch_hint()):"null"},
        {"possibleQualifiedName",possible_qualified_name()?parts_json(*possible_qualified_name()):"null"}};
}
LogicalPlan::Ptr UnresolvedFunctionName::copy_with_expressions(Expressions e) const {
    leaf_fields(e.empty());auto access = CurrentAccess::get();return NodeFactory<UnresolvedFunctionName>::make(access, multipart_identifier(),command_name(),require_persistent(),func_type_mismatch_hint(),possible_qualified_name());
}
LogicalPlan::Ptr UnresolvedFunctionName::copy_with_children(Children c) const {
    leaf_fields(c.empty());auto access = CurrentAccess::get();return NodeFactory<UnresolvedFunctionName>::make(access, multipart_identifier(),command_name(),require_persistent(),func_type_mismatch_hint(),possible_qualified_name());
}
bool UnresolvedFunctionName::same_parameters(const LogicalPlan &p) const {
    const auto &other=static_cast<const UnresolvedFunctionName &>(p);
    return multipart_identifier()==other.multipart_identifier()&&command_name()==other.command_name()&&require_persistent()==other.require_persistent()&&func_type_mismatch_hint()==other.func_type_mismatch_hint()&&possible_qualified_name()==other.possible_qualified_name();
}
size_t UnresolvedFunctionName::parameter_hash() const {
    auto hash=parts_hash(multipart_identifier(),std::hash<std::string>{}(command_name())^size_t(require_persistent()));
    if(func_type_mismatch_hint())hash^=std::hash<std::string>{}(*func_type_mismatch_hint())+1;
    if(possible_qualified_name())hash^=parts_hash(*possible_qualified_name(),1);
    return hash;
}
} // namespace lemo::catalyst
