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
#include "cspark/catalyst/catalog/catalog_plugin.hpp"
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/plans/logical/planning_native_relations.hpp"
namespace cspark::catalyst {
using CatalogFactory = PlanningClosure<PlanningBorrow<const CatalogPlugin>()>;
struct CatalogRegistration {
    CatalogFactory factory;
    CaseInsensitiveStringMap options;
};
class CatalogRegistrationStored {
    using Captures = typename FieldCodec<CatalogFactory>::Stored;
    using Options = QualifiedNative<CaseInsensitiveStringMap>;
    friend struct FieldCodec<CatalogRegistration>;
    friend struct FieldRead<CatalogRegistrationStored>;
    explicit CatalogRegistrationStored(std::tuple<Captures, Options> &&values) noexcept : fields_(std::move(values)) {}
public:
    CatalogRegistrationStored(CatalogRegistrationStored &&) noexcept = default;
    CatalogRegistrationStored(const CatalogRegistrationStored &) = default;
    CatalogRegistrationStored &operator=(CatalogRegistrationStored &&) noexcept = default;
    CatalogRegistrationStored &operator=(const CatalogRegistrationStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<decltype(fields_)>::pin_into(access, fields_); }
private:
    PlanningFields<Captures, Options> fields_;
};
template<> struct PlanningFieldTraits<CatalogRegistrationStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const CatalogRegistrationStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const CatalogRegistrationStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<CatalogRegistration> {
    using Stored = CatalogRegistrationStored;
    static Stored store(PlanningOwnerAccess &access, const CatalogRegistration &value) {
        return Stored({FieldCodec<CatalogFactory>::store(access, value.factory), qualify_native(value.options)});
    }
};
template<> struct FieldRead<CatalogRegistrationStored> {
    using Local = CatalogRegistration;
    static Local read(PlanningOwnerAccess &access, const CatalogRegistrationStored &value) {
        value.pin_into(access);
        return {FieldRead<CatalogRegistrationStored::Captures>::read(access, value.fields_.get<0>()), value.fields_.get<1>().get()};
    }
};
class CatalogManagerSettings final : public execution::PlanningHeapObject {
    using Registry = std::map<std::string, CatalogRegistrationStored>;
    using Values = std::tuple<std::string, std::string, std::string, Registry>;
    struct GCArgs { Values fields; };
    friend struct NodeFactory<CatalogManagerSettings>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::string default_catalog = "spark_catalog",
            std::string default_database = "default", std::string implementation = "builtin",
            const std::map<std::string, CatalogRegistration> &registrations = {}) {
        Registry stored;
        for (const auto &entry : registrations) stored.emplace(entry.first, FieldCodec<CatalogRegistration>::store(access, entry.second));
        return {{std::move(default_catalog), std::move(default_database), std::move(implementation), std::move(stored)}};
    }
public:
    CatalogManagerSettings(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    const std::string &default_catalog() const { return fields_.get<0>(); }
    const std::string &default_database() const { return fields_.get<1>(); }
    const std::string &v2_session_catalog_implementation() const { return fields_.get<2>(); }
    void set_default_catalog(std::string value) const { fields_.get<0>() = std::move(value); }
    void set_default_database(std::string value) const { fields_.get<1>() = std::move(value); }
    void set_v2_session_catalog_implementation(std::string value) const { fields_.get<2>() = std::move(value); }
    bool register_catalog(std::string name, const CatalogRegistration &registration) const {
        auto access = execution::CurrentAccess::get();
        auto stored = FieldCodec<CatalogRegistration>::store(access, registration);
        return fields_.get<3>().emplace(std::move(name), std::move(stored)).second;
    }
    void set_catalog_registration(std::string name, const CatalogRegistration &registration) const {
        auto access = execution::CurrentAccess::get();
        auto stored = FieldCodec<CatalogRegistration>::store(access, registration);
        fields_.get<3>().insert_or_assign(std::move(name), std::move(stored));
    }
    bool remove_catalog_registration(const std::string &name) const { return fields_.get<3>().erase(name) != 0; }
    std::optional<CatalogRegistration> registration(const std::string &name) const {
        auto access = execution::CurrentAccess::get();
        const auto &registrations = fields_.get<3>();
        const auto found = registrations.find(name);
        return found == registrations.end() ? std::nullopt : std::optional<CatalogRegistration>(FieldRead<CatalogRegistrationStored>::read(access, found->second));
    }
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
private:
    mutable PlanningFields<std::string, std::string, std::string, Registry> fields_;
};
class Catalogs {
public:
    static PlanningBorrow<const CatalogPlugin> load(const std::string &, const CatalogManagerSettings &);
};
} // namespace cspark::catalyst
