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
class LookupCatalogSettingsStored {
    friend struct FieldCodec<LookupCatalogSettings>;
    friend struct FieldRead<LookupCatalogSettingsStored>;
    explicit LookupCatalogSettingsStored(std::string value) noexcept : fields_(std::tuple<std::string>(std::move(value))) {}
public:
    LookupCatalogSettingsStored(LookupCatalogSettingsStored &&) noexcept = default;
    LookupCatalogSettingsStored(const LookupCatalogSettingsStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
private:
    PlanningFields<std::string> fields_;
};
template<> struct PlanningFieldTraits<LookupCatalogSettingsStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const LookupCatalogSettingsStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const LookupCatalogSettingsStored &) { (void)access.frame_stamp(); }
};
template<> struct FieldCodec<LookupCatalogSettings> {
    using Stored = LookupCatalogSettingsStored;
    static Stored store(PlanningOwnerAccess &access, LookupCatalogSettings value) {
        (void)access.frame_stamp(); return Stored(std::move(value.global_temp_database));
    }
};
template<> struct FieldRead<LookupCatalogSettingsStored> {
    using Local = LookupCatalogSettings;
    static Local read(PlanningOwnerAccess &access, const LookupCatalogSettingsStored &value) {
        (void)access.frame_stamp(); return {value.fields_.get<0>()};
    }
};

class LookupCatalog : public cppgc::GarbageCollectedMixin {
public:
    using Catalog = PlanningBorrow<const CatalogPlugin>;
    using CatalogIdentifier = std::pair<Catalog, std::shared_ptr<const Identifier>>;
    virtual ~LookupCatalog() = default;
    Catalog current_catalog() const;
    static std::optional<CatalogIdentifier> catalog_and_identifier(PlanningBorrow<const CatalogManager>,
        const LookupCatalogSettings &, const std::vector<std::string> &);
    std::optional<CatalogIdentifier> catalog_and_identifier(const std::vector<std::string> &) const;
    std::optional<CatalogIdentifier> session_catalog_and_identifier(const std::vector<std::string> &) const;
    std::optional<CatalogIdentifier> non_session_catalog_and_identifier(const std::vector<std::string> &) const;
    std::pair<Catalog, std::vector<std::string>> catalog_and_namespace(const std::vector<std::string> &) const;
    std::optional<std::shared_ptr<const TableIdentifier>> as_table_identifier(const std::vector<std::string> &) const;
protected:
    using LookupBaseGCArgs = LookupCatalogSettingsStored;
    static LookupBaseGCArgs prepare_lookup_base(PlanningOwnerAccess &access, LookupCatalogSettings settings = {}) {
        return FieldCodec<LookupCatalogSettings>::store(access, std::move(settings));
    }
    LookupCatalog(PlanningOwnerAccess &, LookupBaseGCArgs &&settings) noexcept
        : fields_(std::tuple<LookupCatalogSettingsStored>(std::move(settings))) {}
    virtual PlanningBorrow<const CatalogManager> catalog_manager() const = 0;
    LookupCatalogSettings lookup_catalog_settings() const {
        auto access = execution::CurrentAccess::get(); return FieldRead<LookupCatalogSettingsStored>::read(access, fields_.get<0>());
    }
public:
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    PlanningFields<LookupCatalogSettingsStored> fields_;
};
} // namespace cspark::catalyst
