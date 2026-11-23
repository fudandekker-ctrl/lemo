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
#include "cspark/catalyst/catalog/catalog_manager.hpp"
#include "cspark/catalyst/catalog/identifier.hpp"
namespace cspark::catalyst {
struct TableIdentifier;
struct LookupCatalogSettings { std::string global_temp_database = "global_temp"; };
class LookupCatalog {
public:
    using Catalog = std::shared_ptr<CatalogPlugin>;
    using CatalogIdentifier = std::pair<Catalog, std::shared_ptr<const Identifier>>;
    virtual ~LookupCatalog() = default;
    Catalog current_catalog() const;
    std::optional<CatalogIdentifier> catalog_and_identifier(const std::vector<std::string> &) const;
    std::optional<CatalogIdentifier> session_catalog_and_identifier(const std::vector<std::string> &) const;
    std::optional<CatalogIdentifier> non_session_catalog_and_identifier(const std::vector<std::string> &) const;
    std::pair<Catalog, std::vector<std::string>> catalog_and_namespace(const std::vector<std::string> &) const;
    std::optional<std::shared_ptr<const TableIdentifier>> as_table_identifier(const std::vector<std::string> &) const;
protected:
    explicit LookupCatalog(LookupCatalogSettings settings = {}) : settings_(std::move(settings)) {}
    virtual CatalogManager &catalog_manager() const = 0;
private:
    const LookupCatalogSettings settings_;
};
} // namespace cspark::catalyst
