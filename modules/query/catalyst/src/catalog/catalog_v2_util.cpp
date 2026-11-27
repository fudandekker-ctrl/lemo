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
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/current_user_context.hpp"
#include "lemo/catalyst/catalog/catalog_errors.hpp"
#include "lemo/catalyst/catalog/function_catalog.hpp"
#include <stdexcept>
#include "lemo/catalyst/plans/query_plan.hpp"
#include "lemo/catalyst/analysis/check_analysis.hpp"
namespace lemo::catalyst {
PlanningBorrow<const UnboundFunction> CatalogV2Util::load_function(
        const PlanningBorrow<const CatalogPlugin> &catalog, const Identifier &identifier) {
    try { return as_function_catalog(catalog)->load_function(identifier); }
    catch (const NoSuchFunctionException &) { return {}; }
    catch (const NoSuchDatabaseException &) { return {}; }
}
namespace {
// Java String.split(",") drops trailing empty segments except for a sole empty input.
std::set<TableWritePrivilege> parse_write_privileges(const std::string &text) {
    std::vector<std::string> tokens;
    size_t start = 0;
    while (true) {
        const auto end = text.find(',', start);
        tokens.push_back(text.substr(start, end == std::string::npos ? end : end - start));
        if (end == std::string::npos) break;
        start = end + 1;
    }
    if (!text.empty()) while (!tokens.empty() && tokens.back().empty()) tokens.pop_back();
    std::set<TableWritePrivilege> result;
    for (auto token : tokens) {
        size_t begin = 0, end = token.size();
        while (begin < end && static_cast<unsigned char>(token[begin]) <= 0x20) ++begin;
        while (end > begin && static_cast<unsigned char>(token[end - 1]) <= 0x20) --end;
        token = token.substr(begin, end - begin);
        if (token == "INSERT") result.insert(TableWritePrivilege::INSERT);
        else if (token == "UPDATE") result.insert(TableWritePrivilege::UPDATE);
        else if (token == "DELETE") result.insert(TableWritePrivilege::DELETE);
        else throw std::invalid_argument("No enum constant TableWritePrivilege." + token);
    }
    return result;
}
}
PlanSchema CatalogV2Util::v2_columns_to_struct_type(const std::vector<Column::Ptr> &columns) {
    PlanSchema schema;
    for (const auto &column : columns) {
        if (!column) throw std::invalid_argument("null V2 Column");
        if (column->metadata_in_json()) throw UnsupportedAnalysisPath("Metadata.fromJson for V2 Column");
        if (column->default_value()) throw UnsupportedAnalysisPath("CatalogV2Util.encodeDefaultValue");
        MetadataBuilder metadata;
        if (const auto comment = column->comment()) metadata.put("comment", *comment);
        const auto type = column->data_type();
        schema.fields.push_back({column->name(), type.native_type, column->nullable(), metadata.build(), type.annotations});
    }
    return schema;
}
TableCatalog::TablePtr CatalogV2Util::get_table(const PlanningBorrow<const CatalogPlugin> &catalog,
        const Identifier &id, const std::optional<TimeTravelSpec> &time_travel,
        const std::optional<std::string> &write_privileges) {
    if (time_travel) {
        if (write_privileges) throw std::invalid_argument("Should not write to a table with time travel");
        return std::visit([&](const auto &spec) -> TableCatalog::TablePtr {
            using Spec = std::decay_t<decltype(spec)>;
            if constexpr (std::is_same_v<Spec, AsOfVersion>) return as_table_catalog(catalog)->load_table(id, spec.version);
            else return as_table_catalog(catalog)->load_table(id, spec.timestamp);
        }, *time_travel);
    }
    if (write_privileges) {
        const auto privileges = parse_write_privileges(*write_privileges);
        return as_table_catalog(catalog)->load_table(id, privileges);
    }
    return as_table_catalog(catalog)->load_table(id);
}
TableCatalog::TablePtr CatalogV2Util::load_table(const PlanningBorrow<const CatalogPlugin> &catalog,
        const Identifier &id, const std::optional<TimeTravelSpec> &time_travel,
        const std::optional<std::string> &write_privileges) {
    try { return get_table(catalog, id, time_travel, write_privileges); }
    catch (const NoSuchTableException &) { return {}; }
    catch (const NoSuchDatabaseException &) { return {}; }
}
bool CatalogV2Util::is_session_catalog(const PlanningBorrow<const CatalogPlugin> &catalog) {
    if (!catalog) throw std::invalid_argument("null session catalog classification");
    auto name = catalog->name();
    for (char &c : name) {
        if (static_cast<unsigned char>(c)>=128) throw UnsupportedAnalysisPath("session catalog Unicode case comparison");
        if (c>='A' && c<='Z') c = static_cast<char>(c-'A'+'a');
    }
    return name == "spark_catalog";
}
TableSpec::Properties CatalogV2Util::with_default_ownership(TableSpec::Properties properties) {
    properties.insert_or_assign(TableCatalog::PROP_OWNER, CurrentUserContext::get_current_user());
    return properties;
}
TableSpec::Properties CatalogV2Util::convert_table_properties(TableSpec::Ptr spec) {
    if (!spec) throw std::invalid_argument("null TableSpec");
    auto properties = spec->properties();
    const auto append = [&](const TableSpec::Properties &values) {
        for (const auto &entry : values) properties.insert_or_assign(entry.first, entry.second);
    };
    append(spec->options());
    for (const auto &entry : spec->options()) properties.insert_or_assign(std::string(TableCatalog::OPTION_PREFIX) + entry.first, entry.second);
    if (auto serde = spec->serde()) {
        if (auto formats = serde->format_classes()) {
            properties.insert_or_assign("hive.input-format", formats->input());
            properties.insert_or_assign("hive.output-format", formats->output());
        }
        if (serde->stored_as()) properties.insert_or_assign("hive.stored-as", *serde->stored_as());
        if (serde->serde()) properties.insert_or_assign("hive.serde", *serde->serde());
        for (const auto &entry : serde->serde_properties()) properties.insert_or_assign(std::string(TableCatalog::OPTION_PREFIX) + entry.first, entry.second);
    }
    if (spec->external()) properties.insert_or_assign(TableCatalog::PROP_EXTERNAL, "true");
    const auto set = [&](const char *key, const std::optional<std::string> &value) { if (value) properties.insert_or_assign(key, *value); };
    set(TableCatalog::PROP_PROVIDER, spec->provider());
    set(TableCatalog::PROP_COMMENT, spec->comment());
    set(TableCatalog::PROP_COLLATION, spec->collation());
    set(TableCatalog::PROP_LOCATION, spec->location());
    return with_default_ownership(std::move(properties));
}
} // namespace lemo::catalyst
