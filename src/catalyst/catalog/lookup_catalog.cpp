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
#include "cspark/catalyst/catalog/lookup_catalog.hpp"
#include "cspark/catalyst/catalog/catalog_errors.hpp"
namespace cspark::catalyst {
LookupCatalog::Catalog LookupCatalog::current_catalog() const { return catalog_manager()->current_catalog(); }
std::optional<LookupCatalog::CatalogIdentifier> LookupCatalog::catalog_and_identifier(
        const std::vector<std::string> &parts) const {
    return catalog_and_identifier(catalog_manager(), lookup_catalog_settings(), parts);
}
std::optional<LookupCatalog::CatalogIdentifier> LookupCatalog::catalog_and_identifier(
        PlanningBorrow<const CatalogManager> manager, const LookupCatalogSettings &settings,
        const std::vector<std::string> &parts) {
    if (parts.empty()) throw std::invalid_argument("empty catalog identifier");
    if (parts.size() == 1) return CatalogIdentifier{manager->current_catalog(), Identifier::of(manager->current_namespace(), parts[0])};
    Catalog catalog;
    std::vector<std::string> identifier = parts;
    if (catalog_name_equals_ignore_case(parts[0], settings.global_temp_database)) catalog = manager->v2_session_catalog();
    else {
        try { catalog = manager->catalog(parts[0]); identifier.erase(identifier.begin()); }
        catch (const CatalogNotFoundException &) { catalog = manager->current_catalog(); }
    }
    auto name = identifier.back(); identifier.pop_back();
    return CatalogIdentifier{catalog, Identifier::of(std::move(identifier), std::move(name))};
}
std::optional<LookupCatalog::CatalogIdentifier> LookupCatalog::session_catalog_and_identifier(
    const std::vector<std::string> &parts) const {
    auto result = catalog_and_identifier(parts);
    if (result && catalog_name_equals_ignore_case(result->first->name(), CatalogManager::SESSION_CATALOG_NAME)) return result;
    return {};
}
std::optional<LookupCatalog::CatalogIdentifier> LookupCatalog::non_session_catalog_and_identifier(
    const std::vector<std::string> &parts) const {
    auto result = catalog_and_identifier(parts);
    if (result && !catalog_name_equals_ignore_case(result->first->name(), CatalogManager::SESSION_CATALOG_NAME)) return result;
    return {};
}
std::pair<LookupCatalog::Catalog, std::vector<std::string>> LookupCatalog::catalog_and_namespace(
    const std::vector<std::string> &parts) const {
    if (parts.empty()) throw std::invalid_argument("empty catalog namespace");
    try {
        auto catalog = catalog_manager()->catalog(parts[0]);
        return {catalog, {parts.begin() + 1, parts.end()}};
    } catch (const CatalogNotFoundException &) { return {current_catalog(), parts}; }
}
std::optional<std::shared_ptr<const TableIdentifier>> LookupCatalog::as_table_identifier(
    const std::vector<std::string> &) const {
    throw UnsupportedMetadataOperation("LookupCatalog.AsTableIdentifier legacy identifier");
}
} // namespace cspark::catalyst
