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
#include "cspark/catalyst/catalog/identifier.hpp"
#include "cspark/catalyst/trees/planning_fields.hpp"
#include "cspark/catalyst/plans/logical/planning_native_relations.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
#include <optional>
#include <unordered_map>
namespace cspark::catalyst {
class Literal;
class ResolvedIdentifier;
// VariableManager.scala: values remain DuckDB-owned Literal expressions.
struct VariableDefinition {
    std::shared_ptr<const Identifier> identifier;
    std::string default_value_sql;
    PlanningBorrow<const Literal> current_value;
};
class VariableDefinitionStored {
    using IdentifierField = QualifiedNative<std::shared_ptr<const Identifier>>;
    friend struct FieldCodec<VariableDefinition>;
    friend struct FieldRead<VariableDefinitionStored>;
    explicit VariableDefinitionStored(std::tuple<IdentifierField, std::string, cppgc::Member<const Literal>> &&values) noexcept
        : fields_(std::move(values)) {}
public:
    VariableDefinitionStored(VariableDefinitionStored &&) noexcept = default;
    VariableDefinitionStored(const VariableDefinitionStored &) = default;
    VariableDefinitionStored &operator=(VariableDefinitionStored &&) noexcept = default;
    VariableDefinitionStored &operator=(const VariableDefinitionStored &) = default;
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
    void pin_into(PlanningOwnerAccess &access) const { PlanningFieldTraits<decltype(fields_)>::pin_into(access, fields_); }
private:
    PlanningFields<IdentifierField, std::string, cppgc::Member<const Literal>> fields_;
};
template<> struct PlanningFieldTraits<VariableDefinitionStored> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const VariableDefinitionStored &value) { value.Trace(visitor); }
    static void pin_into(PlanningOwnerAccess &access, const VariableDefinitionStored &value) { value.pin_into(access); }
};
template<> struct FieldCodec<VariableDefinition> {
    using Stored = VariableDefinitionStored;
    static Stored store(PlanningOwnerAccess &access, const VariableDefinition &value) {
        return Stored({qualify_native(value.identifier), value.default_value_sql, access.member(value.current_value)});
    }
};
template<> struct FieldRead<VariableDefinitionStored> {
    using Local = VariableDefinition;
    static Local read(PlanningOwnerAccess &access, const VariableDefinitionStored &value) {
        value.pin_into(access);
        return {value.fields_.get<0>().get(), value.fields_.get<1>(), access.local(value.fields_.get<2>())};
    }
};
// Names are case-sensitive. Callers perform query-configured name normalization.
class VariableManager : public execution::PlanningHeapObject {
protected:
    explicit VariableManager(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
public:
    virtual ~VariableManager() = default;
    virtual void create(const std::vector<std::string> &, VariableDefinition, bool override_if_exists) const = 0;
    virtual void set(const std::vector<std::string> &, VariableDefinition) const = 0;
    virtual std::optional<VariableDefinition> get(const std::vector<std::string> &) const = 0;
    virtual bool remove(const std::vector<std::string> &) const = 0;
    virtual PlanningBorrow<const ResolvedIdentifier> qualify(const std::string &) const = 0;
    virtual void clear() const = 0;
    virtual bool is_empty() const = 0;
};
class TempVariableManager final : public VariableManager {
private:
    using Registry = std::unordered_map<std::string, VariableDefinitionStored>;
    struct GCArgs { std::tuple<Registry> fields; };
    friend struct NodeFactory<TempVariableManager>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {{Registry{}}}; }
public:
    TempVariableManager(PlanningOwnerAccess &access, GCArgs &&args) noexcept : VariableManager(access), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
    void create(const std::vector<std::string> &, VariableDefinition, bool override_if_exists) const override;
    void set(const std::vector<std::string> &, VariableDefinition) const override;
    std::optional<VariableDefinition> get(const std::vector<std::string> &) const override;
    bool remove(const std::vector<std::string> &) const override;
    PlanningBorrow<const ResolvedIdentifier> qualify(const std::string &) const override;
    void clear() const override;
    bool is_empty() const override;
private:
    mutable PlanningFields<Registry> fields_;
};
} // namespace cspark::catalyst
