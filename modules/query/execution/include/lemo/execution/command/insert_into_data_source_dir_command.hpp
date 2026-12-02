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
#include "lemo/execution/command/table_descriptions.hpp"
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
namespace lemo::execution::command {
class InsertIntoDataSourceDirCommand final : public LeafRunnableCommand, public catalyst::CTEInChildrenMarker {
    using StorageFields = std::tuple<std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, std::optional<std::string>, bool, std::map<std::string, std::string>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<StorageFields, std::string, cppgc::Member<const catalyst::LogicalPlan>, bool> fields; };
    friend struct catalyst::NodeFactory<InsertIntoDataSourceDirCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::CatalogStorageFormat storage, std::string provider, Ptr query, bool overwrite) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        if (!query) throw std::invalid_argument("InsertIntoDataSourceDirCommand requires query");
        StorageFields format{std::move(storage.location_uri), std::move(storage.input_format), std::move(storage.output_format), std::move(storage.serde), storage.compressed, std::move(storage.properties)};
        return {std::move(origin), std::move(children), {std::move(format), std::move(provider), access.member(query), overwrite}};
    }
public:
    InsertIntoDataSourceDirCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    catalyst::CatalogStorageFormat storage() const {
        const auto &stored = fields_.get<0>();
        return {std::get<0>(stored), std::get<1>(stored), std::get<2>(stored), std::get<3>(stored), std::get<4>(stored), std::get<5>(stored)};
    }
    const std::string &provider() const { return fields_.get<1>(); }
    Ptr query() const { return CurrentAccess::get().local(fields_.get<2>()); }
    bool overwrite() const { return fields_.get<3>(); }
    std::vector<AnyPtr> inner_children() const override { return {query()}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("InsertIntoDataSourceDirCommand LP has no enabled directory writer"); }
    Ptr with_cte_defs(const catalyst::WithCTE::Definitions &definitions) const override {
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<InsertIntoDataSourceDirCommand>::make(access, storage(), provider(), catalyst::NodeFactory<catalyst::WithCTE>::make(access, query(), definitions), overwrite());
    }
    std::string node_name() const override { return "InsertIntoDataSourceDirCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return storage_json() + ',' + quote_json(provider()) + ',' + query()->as_code() + ',' + (overwrite() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"storage", storage_json()}, {"provider", quote_json(provider())}, {"query", query()->to_json()}, {"overwrite", overwrite() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("InsertIntoDataSourceDirCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<InsertIntoDataSourceDirCommand>::make(access, storage(), provider(), query(), overwrite());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("InsertIntoDataSourceDirCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const InsertIntoDataSourceDirCommand &>(plan);
        return fields_.get<0>() == other.fields_.get<0>() && provider() == other.provider() && query()->fast_equals(*other.query()) && overwrite() == other.overwrite();
    }
    size_t parameter_hash() const override { return std::hash<std::string>{}(storage_json()) ^ std::hash<std::string>{}(provider()) ^ query()->hash_code() ^ std::hash<bool>{}(overwrite()); }
private:
    std::string storage_json() const {
        const auto value = storage();
        return "{\"locationUri\":" + table_description_detail::json(value.location_uri) + ",\"inputFormat\":" + table_description_detail::json(value.input_format) +
            ",\"outputFormat\":" + table_description_detail::json(value.output_format) + ",\"serde\":" + table_description_detail::json(value.serde) +
            ",\"compressed\":" + (value.compressed ? "true" : "false") + ",\"properties\":" + table_description_detail::json(value.properties) + '}';
    }
    catalyst::PlanningFields<StorageFields, std::string, cppgc::Member<const catalyst::LogicalPlan>, bool> fields_;
};
} // namespace lemo::execution::command
