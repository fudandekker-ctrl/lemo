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
#include "lemo/catalyst/catalog/catalog_manager.hpp"
#include "lemo/catalyst/catalog/supports_namespaces.hpp"
#include "lemo/catalyst/util/attribute_name_parser.hpp"
#include <algorithm>
#include <locale>
#include <regex>
#include <string_view>
namespace lemo::catalyst {
namespace {
// Spark 4.0.1 StringUtils.filterPattern supplies the alternative and wildcard rules.
std::vector<std::regex> catalog_name_patterns(std::string_view pattern) {
    while (!pattern.empty() && static_cast<unsigned char>(pattern.front()) <= ' ') pattern.remove_prefix(1);
    while (!pattern.empty() && static_cast<unsigned char>(pattern.back()) <= ' ') pattern.remove_suffix(1);
    std::vector<std::regex> patterns;
    if (!pattern.empty()) {
        while (!pattern.empty() && pattern.back() == '|') pattern.remove_suffix(1);
        if (pattern.empty()) return patterns;
    }
    do {
        const auto separator = pattern.find('|');
        const auto alternative = pattern.substr(0, separator);
        std::string expression;
        for (const char character : alternative) {
            if (character == '*') expression += ".*";
            else expression += character;
        }
        try {
            std::regex matcher;
            matcher.imbue(std::locale::classic());
            matcher.assign(expression, std::regex::ECMAScript | std::regex::icase);
            patterns.push_back(std::move(matcher));
        } catch (const std::regex_error &) {
            // An invalid alternative does not affect any other alternative.
        }
        if (separator == std::string_view::npos) break;
        pattern.remove_prefix(separator + 1);
    } while (!pattern.empty());
    return patterns;
}
}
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
PlanningBorrow<const CatalogPlugin> Catalogs::load(const std::string &name, const CatalogManagerSettings &settings) {
    auto entry = settings.registration(name);
    // Source SPARK-39079: configuration existence precedes dotted-name validation.
    if (!entry) throw CatalogNotFoundException(name);
    if (name.find('.') != std::string::npos) throw UnsupportedMetadataOperation("configured catalog name contains dot: " + name);
    if (!entry->factory) throw std::invalid_argument("empty catalog plugin factory: " + name);
    auto plugin = entry->factory();
    if (!plugin) throw std::invalid_argument("catalog plugin factory returned null: " + name);
    plugin->initialize(name, entry->options);
    return plugin;
}
CatalogManager::BaseGCArgs CatalogManager::prepare_base(PlanningOwnerAccess &access, Plugin default_catalog,
        Session session, Settings settings) {
    if (!session || !default_catalog || !settings) throw std::invalid_argument("null CatalogManager dependency");
    auto variables = NodeFactory<TempVariableManager>::make(access);
    return {{access.member(session), access.member(default_catalog), access.member(settings), CatalogsMap{},
        std::nullopt, std::nullopt, access.member(variables)}};
}
CatalogManager::CatalogManager(PlanningOwnerAccess &access, BaseGCArgs &&args) noexcept
    : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
CatalogManager::Plugin CatalogManager::catalog(const std::string &name) const {
    auto access = execution::CurrentAccess::get();
    if (catalog_name_equals_ignore_case(name, SESSION_CATALOG_NAME)) return v2_session_catalog();
    auto &catalogs = fields_.get<3>();
    auto found = catalogs.find(name);
    if (found != catalogs.end()) return access.local(found->second);
    auto plugin = Catalogs::load(name, *settings());
    catalogs.emplace(name, access.member(plugin));
    return plugin;
}
bool CatalogManager::is_catalog_registered(const std::string &name) const {
    try { catalog(name); return true; }
    catch (const CatalogNotFoundException &) { return false; }
}
CatalogManager::Plugin CatalogManager::load_v2_session_catalog() const {
    throw UnsupportedMetadataOperation("V2_SESSION_CATALOG implementation/CatalogExtension");
}
CatalogManager::Plugin CatalogManager::v2_session_catalog() const {
    if (settings()->v2_session_catalog_implementation() == "builtin") return default_session_catalog();
    return load_v2_session_catalog();
}
CatalogManager::Plugin CatalogManager::current_catalog() const {
    return catalog(fields_.get<5>().value_or(settings()->default_catalog()));
}
std::vector<std::string> CatalogManager::current_namespace() const {
    auto current = current_catalog();
    const auto defaults = current->name() == SESSION_CATALOG_NAME ?
        std::vector<std::string>{v1_session_catalog()->get_current_database()} : current->default_namespace();
    return fields_.get<4>().value_or(defaults);
}
void CatalogManager::assert_namespace_exist(const std::vector<std::string> &parts) const {
    if (auto *namespaces = dynamic_cast<const SupportsNamespaces *>(&*current_catalog())) {
        if (!namespaces->namespace_exists(parts)) {
            auto full = parts; full.insert(full.begin(), current_catalog()->name());
            throw NoSuchNamespaceException(full);
        }
    }
}
void CatalogManager::set_current_namespace(std::vector<std::string> parts) const {
    if (catalog_name_equals_ignore_case(current_catalog()->name(), SESSION_CATALOG_NAME) && parts.size() == 1)
        v1_session_catalog()->set_current_database_with_name_check(parts.front(), [&](const std::string &) { assert_namespace_exist(parts); });
    else assert_namespace_exist(parts);
    fields_.get<4>() = std::move(parts);
}
void CatalogManager::set_current_catalog(const std::string &name) const {
    if (current_catalog()->name() == name) return;
    catalog(name);
    fields_.get<5>() = name;
    fields_.get<4>().reset();
    v1_session_catalog()->set_current_database(settings()->default_database());
}
std::vector<std::string> CatalogManager::list_catalogs(std::optional<std::string> pattern) const {
    std::vector<std::string> names{SESSION_CATALOG_NAME};
    for (const auto &entry : fields_.get<3>()) names.push_back(entry.first);
    return filter_catalog_names(std::move(names), pattern);
}
std::vector<std::string> filter_catalog_names(std::vector<std::string> names,
        const std::optional<std::string> &pattern) {
    std::sort(names.begin(), names.end());
    names.erase(std::unique(names.begin(), names.end()), names.end());
    if (pattern) {
        const auto alternatives = catalog_name_patterns(*pattern);
        names.erase(std::remove_if(names.begin(), names.end(), [&](const std::string &name) {
            return std::none_of(alternatives.begin(), alternatives.end(), [&](const std::regex &matcher) {
                return std::regex_match(name, matcher);
            });
        }), names.end());
    }
    return names;
}
void CatalogManager::reset() const {
    fields_.get<3>().clear(); fields_.get<4>().reset(); fields_.get<5>().reset();
    v1_session_catalog()->set_current_database(settings()->default_database());
}
PlanningBorrow<const TempVariableManager> CatalogManager::temp_variable_manager() const {
    auto access = execution::CurrentAccess::get(); return access.local(fields_.get<6>());
}
} // namespace lemo::catalyst
