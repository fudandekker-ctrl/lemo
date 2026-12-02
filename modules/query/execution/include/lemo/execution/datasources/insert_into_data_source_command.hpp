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
#include "lemo/execution/command/runnable_command.hpp"
#include "lemo/execution/datasources/logical_relation.hpp"
#include "lemo/catalyst/plans/logical/cte_operators.hpp"
namespace lemo::execution::datasources {
class InsertIntoDataSourceCommand final : public command::LeafRunnableCommand, public catalyst::CTEInChildrenMarker {
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<cppgc::Member<const LogicalRelation>, cppgc::Member<const catalyst::LogicalPlan>, bool> fields; };
    friend struct catalyst::NodeFactory<InsertIntoDataSourceCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, LogicalRelation::Ptr logical_relation, Ptr query, bool overwrite) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<command::RunnableCommand>::prepare_children(access, {});
        if (!logical_relation || !query) throw std::invalid_argument("InsertIntoDataSourceCommand requires logical relation and query");
        return {std::move(origin), std::move(children), {access.member(logical_relation), access.member(query), overwrite}};
    }
public:
    InsertIntoDataSourceCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : command::LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    LogicalRelation::Ptr logical_relation() const { return CurrentAccess::get().local(fields_.get<0>()); }
    Ptr query() const { return CurrentAccess::get().local(fields_.get<1>()); }
    bool overwrite() const { return fields_.get<2>(); }
    std::vector<AnyPtr> inner_children() const override { return {query()}; }
    void Trace(cppgc::Visitor *visitor) const override { command::LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("InsertIntoDataSourceCommand LP has no enabled insertable relation consumer"); }
    Ptr with_cte_defs(const catalyst::WithCTE::Definitions &definitions) const override {
        auto access = CurrentAccess::get();
        return catalyst::NodeFactory<InsertIntoDataSourceCommand>::make(access, logical_relation(), catalyst::NodeFactory<catalyst::WithCTE>::make(access, query(), definitions), overwrite());
    }
    std::string node_name() const override { return "InsertIntoDataSourceCommand"; }
    std::string arg_string(int32_t) const override { return code_arguments(); }
    std::string code_arguments() const override { return logical_relation()->as_code() + ',' + query()->as_code() + ',' + (overwrite() ? "true" : "false"); }
    JsonFields json_fields() const override { return {{"logicalRelation", logical_relation()->to_json()}, {"query", query()->to_json()}, {"overwrite", overwrite() ? "true" : "false"}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("InsertIntoDataSourceCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<InsertIntoDataSourceCommand>::make(access, logical_relation(), query(), overwrite());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("InsertIntoDataSourceCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override {
        const auto &other = static_cast<const InsertIntoDataSourceCommand &>(plan);
        return logical_relation()->fast_equals(*other.logical_relation()) && query()->fast_equals(*other.query()) && overwrite() == other.overwrite();
    }
    size_t parameter_hash() const override { return (logical_relation()->hash_code() * 31 + query()->hash_code()) * 31 + size_t(overwrite()); }
private:
    catalyst::PlanningFields<cppgc::Member<const LogicalRelation>, cppgc::Member<const catalyst::LogicalPlan>, bool> fields_;
};
} // namespace lemo::execution::datasources
