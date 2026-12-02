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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/expressions/planning_native_values.hpp"
#include "lemo/execution/command/table_creation_descriptions.hpp"
#include "lemo/sql/save_mode.hpp"
namespace lemo::execution::datasources {
// Spark 4.0.1 execution/datasources/ddl.scala:43-70. An unresolved
// declaration, distinct from the later runnable catalog/table-write commands.
class CreateTable final : public catalyst::LogicalPlan {
    using StoredQuery = std::vector<cppgc::Member<const catalyst::LogicalPlan>>;
    using Fields = catalyst::PlanningFields<catalyst::QualifiedNative<catalyst::CatalogTable>, sql::SaveMode, StoredQuery>;
    struct GCArgs { PreparedOrigin origin; Fields fields; };
    friend struct catalyst::NodeFactory<CreateTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::CatalogTable table_desc, sql::SaveMode mode, std::optional<Ptr> query) {
        if (!table_desc.provider) throw std::invalid_argument("The table to be created must have a provider.");
        if (!query && mode != sql::SaveMode::ErrorIfExists && mode != sql::SaveMode::Ignore)
            throw std::invalid_argument("create table without data insertion can only use ErrorIfExists or Ignore as SaveMode.");
        StoredQuery stored;
        if (query) {
            if (!*query) throw std::invalid_argument("CreateTable Some(query) requires a plan");
            stored.push_back(access.member(*query));
        }
        return {capture_origin(), Fields(std::make_tuple(catalyst::qualify_native(std::move(table_desc)), mode, std::move(stored)))};
    }
public:
    CreateTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LogicalPlan(access, std::move(args.origin)), fields_(std::move(args.fields)) {}
    const catalyst::CatalogTable &table_desc() const { return fields_.get<0>().get(); }
    sql::SaveMode mode() const { return fields_.get<1>(); }
    std::optional<Ptr> query() const { if (fields_.get<2>().empty()) return {}; return children()[0]; }
    catalyst::PlanningChildrenView<const catalyst::LogicalPlan> children() const override { return this->member_view(fields_.get<2>()); }
    Attributes output() const override { return {}; }
    bool resolved() const override { return false; }
    void Trace(cppgc::Visitor *visitor) const override { LogicalPlan::Trace(visitor); fields_.Trace(visitor); }
    bool location_qualified_or_absent() const {
        const auto &uri = table_desc().storage.location_uri;
        if (!uri) return true;
        // CatalogStorageFormat stores URI text. On the source URI domain,
        // java.net.URI.isAbsolute means a scheme, including opaque schemes;
        // it does not mean an absolute filesystem path.
        const auto colon = uri->find(':');
        if (colon == std::string::npos || colon == 0) return false;
        const auto alpha = [](char c) { return (c >= 'a' && c <= 'z') || (c >= 'A' && c <= 'Z'); };
        if (!alpha((*uri)[0])) return false;
        for (size_t i = 1; i < colon; ++i) {
            const auto c = (*uri)[i];
            if (!alpha(c) && !(c >= '0' && c <= '9') && c != '+' && c != '-' && c != '.') return false;
        }
        return true;
    }
    std::string node_name() const override { return "CreateTable"; }
    std::string arg_string(int32_t) const override { return table_desc().identifier.to_string() + ',' + mode_text(); }
    std::string code_arguments() const override { return command::table_creation_detail::table_json(table_desc()) + ',' + mode_text() + ',' + (query() ? (*query())->as_code() : "null"); }
    JsonFields json_fields() const override { return {{"tableDesc", command::table_creation_detail::table_json(table_desc())}, {"mode", mode_text()}, {"query", query() ? (*query())->to_json() : "null"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        auto access = CurrentAccess::get();
        if (children.size() != fields_.get<2>().size()) throw std::invalid_argument("CreateTable optional query arity");
        return catalyst::NodeFactory<CreateTable>::make(access, table_desc(), mode(), children.empty() ? std::optional<Ptr>{} : std::optional<Ptr>{children[0]});
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateTable has no expression fields");
        const auto view = children(); return copy_with_children(Children(view.begin(), view.end()));
    }
    bool same_parameters(const LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateTable &>(plan);
        return table_desc() == other.table_desc() && mode() == other.mode() && query().has_value() == other.query().has_value();
    }
    size_t parameter_hash() const override { return table_desc().hash_code() * 31 + static_cast<size_t>(mode()); }
private:
    std::string mode_text() const {
        switch (mode()) {
        case sql::SaveMode::Append: return quote_json("Append");
        case sql::SaveMode::Overwrite: return quote_json("Overwrite");
        case sql::SaveMode::ErrorIfExists: return quote_json("ErrorIfExists");
        case sql::SaveMode::Ignore: return quote_json("Ignore");
        }
        throw std::invalid_argument("invalid native SaveMode");
    }
    Fields fields_;
};
} // namespace lemo::execution::datasources
