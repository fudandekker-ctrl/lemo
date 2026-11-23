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
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/catalog/supports_namespaces.hpp"
#include "cspark/catalyst/util/attribute_name_parser.hpp"
#include <algorithm>
namespace cspark::catalyst {
bool catalog_name_equals_ignore_case(const std::string &left, const std::string &right) {
    const auto lower = [](const std::string &text) {
        std::string value = text;
        for (auto &c : value) {
            if (static_cast<unsigned char>(c) > 127) throw UnsupportedMetadataOperation("non-ASCII catalog-name equalsIgnoreCase");
            if (c >= 'A' && c <= 'Z') c = static_cast<char>(c - 'A' + 'a');
        }
        return value;
    };
    return lower(left) == lower(right);
}
CatalogNotFoundException::CatalogNotFoundException(const std::string &name)
    : NameResolutionError("CATALOG_NOT_FOUND", "42P08",
        {{"catalogName", quote_resolution_name(AttributeNameParser::parse_attribute_name(name))},
         {"config", "\"spark.sql.catalog." + name + "\""}}) {}
std::shared_ptr<CatalogPlugin> Catalogs::load(const std::string &name, const CatalogManagerSettings &settings) {
    auto entry = settings.registrations.find(name);
    // Source SPARK-39079: configuration existence precedes dotted-name validation.
    if (entry == settings.registrations.end()) throw CatalogNotFoundException(name);
    if (name.find('.') != std::string::npos) throw UnsupportedMetadataOperation("configured catalog name contains dot: " + name);
    const auto registration = entry->second;
    if (!registration.factory) throw std::invalid_argument("empty catalog plugin factory: " + name);
    auto plugin = registration.factory();
    if (!plugin) throw std::invalid_argument("catalog plugin factory returned null: " + name);
    plugin->initialize(name, registration.options);
    return plugin;
}
CatalogManager::CatalogManager(std::shared_ptr<CatalogPlugin> default_catalog,
    std::shared_ptr<SessionCatalog> session, std::shared_ptr<CatalogManagerSettings> settings)
    : v1_session_catalog(std::move(session)), default_session_catalog_(std::move(default_catalog)), settings_(std::move(settings)) {
    if (!v1_session_catalog || !default_session_catalog_ || !settings_) throw std::invalid_argument("null CatalogManager dependency");
}
std::shared_ptr<CatalogPlugin> CatalogManager::catalog(const std::string &name) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (catalog_name_equals_ignore_case(name, SESSION_CATALOG_NAME)) return v2_session_catalog();
    auto found = catalogs_.find(name);
    if (found != catalogs_.end()) return found->second;
    auto plugin = Catalogs::load(name, *settings_);
    catalogs_.emplace(name, plugin);
    return plugin;
}
bool CatalogManager::is_catalog_registered(const std::string &name) {
    try { catalog(name); return true; }
    catch (const CatalogNotFoundException &) { return false; }
}
std::shared_ptr<CatalogPlugin> CatalogManager::load_v2_session_catalog() {
    throw UnsupportedMetadataOperation("V2_SESSION_CATALOG implementation/CatalogExtension");
}
std::shared_ptr<CatalogPlugin> CatalogManager::v2_session_catalog() {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (settings_->v2_session_catalog_implementation == "builtin") return default_session_catalog_;
    return load_v2_session_catalog();
}
std::shared_ptr<CatalogPlugin> CatalogManager::current_catalog() {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    return catalog(current_catalog_name_.value_or(settings_->default_catalog));
}
std::vector<std::string> CatalogManager::current_namespace() {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    auto current = current_catalog();
    const auto defaults = current->name() == SESSION_CATALOG_NAME ?
        std::vector<std::string>{v1_session_catalog->get_current_database()} : current->default_namespace();
    return current_namespace_.value_or(defaults);
}
void CatalogManager::assert_namespace_exist(const std::vector<std::string> &parts) {
    if (auto *namespaces = dynamic_cast<const SupportsNamespaces *>(current_catalog().get())) {
        if (!namespaces->namespace_exists(parts)) {
            auto full = parts; full.insert(full.begin(), current_catalog()->name());
            throw NoSuchNamespaceException(full);
        }
    }
}
void CatalogManager::set_current_namespace(std::vector<std::string> parts) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (catalog_name_equals_ignore_case(current_catalog()->name(), SESSION_CATALOG_NAME) && parts.size() == 1)
        v1_session_catalog->set_current_database_with_name_check(parts.front(), [&](const std::string &) { assert_namespace_exist(parts); });
    else assert_namespace_exist(parts);
    current_namespace_ = std::move(parts);
}
void CatalogManager::set_current_catalog(const std::string &name) {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (current_catalog()->name() == name) return;
    catalog(name);
    current_catalog_name_ = name;
    current_namespace_.reset();
    v1_session_catalog->set_current_database(settings_->default_database);
}
std::vector<std::string> CatalogManager::list_catalogs(std::optional<std::string> pattern) const {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    if (pattern) throw UnsupportedMetadataOperation("StringUtils.filterPattern catalog listing");
    std::vector<std::string> names{SESSION_CATALOG_NAME};
    for (const auto &entry : catalogs_) names.push_back(entry.first);
    std::sort(names.begin(), names.end()); names.erase(std::unique(names.begin(), names.end()), names.end());
    return names;
}
void CatalogManager::reset() {
    std::lock_guard<std::recursive_mutex> lock(mutex_);
    catalogs_.clear(); current_namespace_.reset(); current_catalog_name_.reset();
    v1_session_catalog->set_current_database(settings_->default_database);
}
TempVariableManager &CatalogManager::temp_variable_manager() {
    return temp_variable_manager_;
}
} // namespace cspark::catalyst
