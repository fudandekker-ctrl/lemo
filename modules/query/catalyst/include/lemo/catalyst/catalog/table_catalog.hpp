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
#pragma once
#include "lemo/catalyst/catalog/table_write_privilege.hpp"
#include "lemo/catalyst/catalog/catalog_plugin.hpp"
#include "lemo/catalyst/catalog/identifier.hpp"
#include "lemo/catalyst/catalog/table.hpp"
#include "lemo/catalyst/catalog/table_change.hpp"
namespace lemo::catalyst {
enum class TableCatalogCapability {
    SUPPORTS_CREATE_TABLE_WITH_GENERATED_COLUMNS, SUPPORT_COLUMN_DEFAULT_VALUE,
    SUPPORTS_CREATE_TABLE_WITH_IDENTITY_COLUMNS
};
class TableCatalog : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    using TablePtr = PlanningBorrow<const Table>;
    using Partitions = std::vector<std::shared_ptr<const Transform>>;
    using Properties = std::map<std::string, std::string>;
    inline static constexpr const char *PROP_LOCATION = "location";
    inline static constexpr const char *PROP_IS_MANAGED_LOCATION = "is_managed_location";
    inline static constexpr const char *PROP_EXTERNAL = "external";
    inline static constexpr const char *PROP_COMMENT = "comment";
    inline static constexpr const char *PROP_COLLATION = "collation";
    inline static constexpr const char *PROP_PROVIDER = "provider";
    inline static constexpr const char *PROP_OWNER = "owner";
    inline static constexpr const char *OPTION_PREFIX = "option.";
    virtual std::set<TableCatalogCapability> capabilities() const { return {}; }
    virtual std::vector<std::shared_ptr<const Identifier>> list_tables(const std::vector<std::string> &) const = 0;
    virtual TablePtr load_table(const Identifier &) const = 0;
    virtual TablePtr load_table(const Identifier &id, const std::set<TableWritePrivilege> &) const { return load_table(id); }
    virtual TablePtr load_table(const Identifier &, const std::string &version) const;
    virtual TablePtr load_table(const Identifier &, int64_t timestamp) const;
    virtual void invalidate_table(const Identifier &) const {}
    virtual bool table_exists(const Identifier &) const;
    virtual TablePtr create_table(const Identifier &, const PlanSchema &, const Partitions &, const Properties &) const;
    virtual TablePtr create_table(const Identifier &, const std::vector<Column::Ptr> &, const Partitions &, const Properties &) const;
    virtual bool use_nullable_query_schema() const { return true; }
    // Implementations must apply changes in order and reject the whole batch atomically.
    virtual TablePtr alter_table(const Identifier &, const std::vector<TableChange::Ptr> &) const = 0;
    virtual bool drop_table(const Identifier &) const = 0;
    virtual bool purge_table(const Identifier &) const;
    virtual void rename_table(const Identifier &, const Identifier &) const = 0;
};
PlanningBorrow<const TableCatalog> as_table_catalog(const PlanningBorrow<const CatalogPlugin> &);
} // namespace lemo::catalyst
