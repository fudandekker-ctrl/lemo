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
#include "lemo/catalyst/catalog/catalogs.hpp"
#include "lemo/catalyst/catalog/session_catalog.hpp"
#include "lemo/catalyst/catalog/variable_manager.hpp"

namespace lemo::catalyst {
class CatalogManager : public execution::PlanningHeapObject {
    using Plugin = PlanningBorrow<const CatalogPlugin>;
    using Session = PlanningBorrow<const SessionCatalog>;
    using Settings = PlanningBorrow<const CatalogManagerSettings>;
    using CatalogsMap = std::map<std::string, cppgc::Member<const CatalogPlugin>>;
protected:
    struct BaseGCArgs {
        std::tuple<cppgc::Member<const SessionCatalog>, cppgc::Member<const CatalogPlugin>, cppgc::Member<const CatalogManagerSettings>,
            CatalogsMap, std::optional<std::vector<std::string>>, std::optional<std::string>, cppgc::Member<const TempVariableManager>> fields;
    };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &, Plugin, Session, Settings);
    CatalogManager(PlanningOwnerAccess &, BaseGCArgs &&) noexcept;
private:
    struct GCArgs { BaseGCArgs base; };
    friend struct NodeFactory<CatalogManager>;
    static GCArgs prepare(PlanningOwnerAccess &access, Plugin plugin, Session session, Settings settings) {
        return {prepare_base(access, std::move(plugin), std::move(session), std::move(settings))};
    }
    static GCArgs prepare(PlanningOwnerAccess &access, Plugin plugin, Session session) {
        auto settings = NodeFactory<CatalogManagerSettings>::make(access);
        return prepare(access, std::move(plugin), std::move(session), std::move(settings));
    }
public:
    inline static constexpr const char *SESSION_CATALOG_NAME = "spark_catalog";
    inline static constexpr const char *SYSTEM_CATALOG_NAME = "system";
    inline static constexpr const char *SESSION_NAMESPACE = "session";
    CatalogManager(PlanningOwnerAccess &access, GCArgs &&args) noexcept : CatalogManager(access, std::move(args.base)) {}
    virtual ~CatalogManager() = default;
    virtual Plugin catalog(const std::string &) const;
    virtual bool is_catalog_registered(const std::string &) const;
    virtual Plugin v2_session_catalog() const;
    virtual Plugin current_catalog() const;
    virtual std::vector<std::string> current_namespace() const;
    virtual void set_current_namespace(std::vector<std::string>) const;
    virtual void set_current_catalog(const std::string &) const;
    virtual std::vector<std::string> list_catalogs(std::optional<std::string> pattern = {}) const;
    virtual void reset() const;
    virtual PlanningBorrow<const TempVariableManager> temp_variable_manager() const;
    Session v1_session_catalog() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<0>()); }
    Settings settings() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<2>()); }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    void assert_namespace_exist(const std::vector<std::string> &) const;
    Plugin load_v2_session_catalog() const;
    Plugin default_session_catalog() const { auto access = execution::CurrentAccess::get(); return access.local(fields_.get<1>()); }
    mutable PlanningFields<cppgc::Member<const SessionCatalog>, cppgc::Member<const CatalogPlugin>, cppgc::Member<const CatalogManagerSettings>,
        CatalogsMap, std::optional<std::vector<std::string>>, std::optional<std::string>, cppgc::Member<const TempVariableManager>> fields_;
};
// Spark StringUtils.filterPattern for short catalog and function names.
std::vector<std::string> filter_catalog_names(std::vector<std::string>, const std::optional<std::string> &);
// Source equalsIgnoreCase is only ported for the supported ASCII metadata domain.
bool catalog_name_equals_ignore_case(const std::string &, const std::string &);
} // namespace lemo::catalyst
