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
#include "cspark/catalyst/catalog/catalogs.hpp"
#include "cspark/catalyst/catalog/session_catalog.hpp"
#include "cspark/catalyst/catalog/variable_manager.hpp"
#include <mutex>
namespace cspark::catalyst {
class CatalogManager {
public:
    inline static constexpr const char *SESSION_CATALOG_NAME = "spark_catalog";
    inline static constexpr const char *SYSTEM_CATALOG_NAME = "system";
    inline static constexpr const char *SESSION_NAMESPACE = "session";
    CatalogManager(std::shared_ptr<CatalogPlugin> default_session_catalog,
                   std::shared_ptr<SessionCatalog> v1_session_catalog,
                   std::shared_ptr<CatalogManagerSettings> settings = std::make_shared<CatalogManagerSettings>());
    virtual ~CatalogManager() = default;
    virtual std::shared_ptr<CatalogPlugin> catalog(const std::string &);
    virtual bool is_catalog_registered(const std::string &);
    virtual std::shared_ptr<CatalogPlugin> v2_session_catalog();
    virtual std::shared_ptr<CatalogPlugin> current_catalog();
    virtual std::vector<std::string> current_namespace();
    virtual void set_current_namespace(std::vector<std::string>);
    virtual void set_current_catalog(const std::string &);
    virtual std::vector<std::string> list_catalogs(std::optional<std::string> pattern = {}) const;
    virtual void reset();
    virtual TempVariableManager &temp_variable_manager();
    const std::shared_ptr<SessionCatalog> v1_session_catalog;
private:
    void assert_namespace_exist(const std::vector<std::string> &);
    std::shared_ptr<CatalogPlugin> load_v2_session_catalog();
    const std::shared_ptr<CatalogPlugin> default_session_catalog_;
    const std::shared_ptr<CatalogManagerSettings> settings_;
    std::map<std::string, std::shared_ptr<CatalogPlugin>> catalogs_;
    std::optional<std::vector<std::string>> current_namespace_;
    std::optional<std::string> current_catalog_name_;
    TempVariableManager temp_variable_manager_;
    mutable std::recursive_mutex mutex_;
};
// Source equalsIgnoreCase is only ported for the supported ASCII metadata domain.
bool catalog_name_equals_ignore_case(const std::string &, const std::string &);
} // namespace cspark::catalyst
