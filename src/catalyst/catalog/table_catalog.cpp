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
#include "cspark/catalyst/catalog/table_catalog.hpp"
#include "cspark/catalyst/catalog/catalog_v2_util.hpp"
#include "cspark/catalyst/catalog/catalog_errors.hpp"
#include "cspark/catalyst/plans/query_plan.hpp"
#include "cspark/catalyst/analysis/check_analysis.hpp"
#include "cspark/catalyst/errors/query_compilation_errors.hpp"
namespace cspark::catalyst {
NoSuchTableException::NoSuchTableException(const Identifier &id)
    : NoSuchTableException([&] { auto parts = id.name_space(); parts.push_back(id.name()); return parts; }()) {}
TableCatalog::TablePtr TableCatalog::load_table(const Identifier &id, const std::string &) const {
    throw NoSuchTableException(id);
}
TableCatalog::TablePtr TableCatalog::load_table(const Identifier &id, int64_t) const {
    throw NoSuchTableException(id);
}
bool TableCatalog::table_exists(const Identifier &id) const {
    try { return bool(load_table(id)); }
    catch (const NoSuchTableException &) { return false; }
}
TableCatalog::TablePtr TableCatalog::create_table(const Identifier &, const PlanSchema &,
        const Partitions &, const Properties &) const {
    throw std::logic_error("You must override one `createTable`. It's preferred to not override the deprecated one.");
}
TableCatalog::TablePtr TableCatalog::create_table(const Identifier &id, const std::vector<Column::Ptr> &columns,
        const Partitions &partitions, const Properties &properties) const {
    return create_table(id, CatalogV2Util::v2_columns_to_struct_type(columns), partitions, properties);
}
bool TableCatalog::purge_table(const Identifier &) const {
    throw UnsupportedAnalysisPath("TableCatalog.purgeTable: UNSUPPORTED_FEATURE.PURGE_TABLE");
}
PlanningBorrow<const TableCatalog> as_table_catalog(const PlanningBorrow<const CatalogPlugin> &plugin) {
    if (!plugin) throw std::invalid_argument("null table catalog plugin");
    auto access = execution::CurrentAccess::get();
    const auto catalog = access.cast<const TableCatalog>(plugin);
    if (!catalog) throw QueryCompilationErrors::missing_catalog_ability_error(plugin->name(), "tables");
    return catalog;
}
} // namespace cspark::catalyst
