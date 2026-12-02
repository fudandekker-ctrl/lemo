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
#include "lemo/execution/command/table_creation_descriptions.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
#include "lemo/sql/save_mode.hpp"
namespace lemo::execution::command {
namespace ctas_description_detail {
inline std::string mode_json(sql::SaveMode mode) {
    switch (mode) {
    case sql::SaveMode::Append: return catalyst::AnyTreeNode::quote_json("Append");
    case sql::SaveMode::Overwrite: return catalyst::AnyTreeNode::quote_json("Overwrite");
    case sql::SaveMode::ErrorIfExists: return catalyst::AnyTreeNode::quote_json("ErrorIfExists");
    case sql::SaveMode::Ignore: return catalyst::AnyTreeNode::quote_json("Ignore");
    }
    throw std::invalid_argument("invalid native SaveMode");
}
}
class CreateDataSourceTableAsSelectCommand final : public LeafRunnableCommand, public catalyst::CTEInChildrenMarker {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<catalyst::QualifiedNative<catalyst::CatalogTable>, sql::SaveMode, cppgc::Member<const catalyst::LogicalPlan>, std::vector<std::string>> fields; };
    friend struct catalyst::NodeFactory<CreateDataSourceTableAsSelectCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, catalyst::CatalogTable table, sql::SaveMode mode, Ptr query, std::vector<std::string> output_column_names) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        if (!query || !query->resolved()) throw std::invalid_argument("CreateDataSourceTableAsSelectCommand requires resolved query");
        (void)ctas_description_detail::mode_json(mode);
        return {std::move(origin), std::move(children), {catalyst::qualify_native(std::move(table)), mode, access.member(query), std::move(output_column_names)}};
    }
public:
    CreateDataSourceTableAsSelectCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const catalyst::CatalogTable &table() const { return fields_.get<0>().get(); }
    sql::SaveMode mode() const { return fields_.get<1>(); }
    Ptr query() const { return CurrentAccess::get().local(fields_.get<2>()); }
    const std::vector<std::string> &output_column_names() const { return fields_.get<3>(); }
    std::vector<AnyPtr> inner_children() const override { return {query()}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("CreateDataSourceTableAsSelectCommand LP has no enabled CTAS consumer"); }
    Ptr with_cte_defs(const catalyst::WithCTE::Definitions &definitions) const override {
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<CreateDataSourceTableAsSelectCommand>::make(access, table(), mode(), catalyst::NodeFactory<catalyst::WithCTE>::make(access, query(), definitions), output_column_names());
    }
    std::string node_name() const override { return "CreateDataSourceTableAsSelectCommand"; }
    std::string arg_string(int32_t) const override { return table().identifier.to_string() + ',' + ctas_description_detail::mode_json(mode()); }
    std::string code_arguments() const override { return table_creation_detail::table_json(table()) + ',' + ctas_description_detail::mode_json(mode()) + ',' + query()->as_code() + ',' + table_description_detail::json(output_column_names()); }
    JsonFields json_fields() const override { return {{"table", table_creation_detail::table_json(table())}, {"mode", ctas_description_detail::mode_json(mode())}, {"query", query()->to_json()}, {"outputColumnNames", table_description_detail::json(output_column_names())}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("CreateDataSourceTableAsSelectCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<CreateDataSourceTableAsSelectCommand>::make(access, table(), mode(), query(), output_column_names());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("CreateDataSourceTableAsSelectCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const CreateDataSourceTableAsSelectCommand &>(plan);
        return table() == other.table() && mode() == other.mode() && query()->fast_equals(*other.query()) && output_column_names() == other.output_column_names();
    }
    size_t parameter_hash() const override {
        size_t hash = table().hash_code() * 31 + static_cast<size_t>(mode());
        hash = hash * 31 + query()->hash_code();
        for (const auto &name : output_column_names()) hash = hash * 31 + std::hash<std::string>{}(name);
        return hash;
    }
private:
    catalyst::PlanningFields<catalyst::QualifiedNative<catalyst::CatalogTable>, sql::SaveMode, cppgc::Member<const catalyst::LogicalPlan>, std::vector<std::string>> fields_;
};
} // namespace lemo::execution::command
