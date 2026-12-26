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
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
namespace lemo::execution::command {
class DropTempViewCommand final : public LeafRunnableCommand {
    using NativeIdentifier = catalyst::QualifiedNative<std::shared_ptr<const catalyst::Identifier>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; std::tuple<NativeIdentifier> fields; };
    friend struct catalyst::NodeFactory<DropTempViewCommand>;
    static GCArgs prepare(PlanningOwnerAccess &access, std::shared_ptr<const catalyst::Identifier> ident) {
        auto origin = capture_origin();
        auto children = catalyst::LeafLike<RunnableCommand>::prepare_children(access, {});
        if (!ident) throw std::invalid_argument("DropTempViewCommand requires an Identifier");
        return {std::move(origin), std::move(children), {catalyst::qualify_native(std::move(ident))}};
    }
public:
    DropTempViewCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafRunnableCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::shared_ptr<const catalyst::Identifier> &ident() const { return fields_.get<0>().get(); }
    void Trace(cppgc::Visitor *visitor) const override { LeafRunnableCommand::Trace(visitor); fields_.Trace(visitor); }
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr) const override { throw std::logic_error("DropTempViewCommand LP has no enabled table metadata consumer"); }
    std::string node_name() const override { return "DropTempViewCommand"; }
    std::string arg_string(int32_t) const override { return ident()->to_string(); }
    std::string code_arguments() const override { return identifier_json(); }
    JsonFields json_fields() const override { return {{"ident", identifier_json()}}; }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children children) const override {
        if (!children.empty()) throw std::invalid_argument("DropTempViewCommand is a leaf");
        auto access = CurrentAccess::get(); return catalyst::NodeFactory<DropTempViewCommand>::make(access, ident());
    }
    Ptr copy_with_expressions(Expressions expressions) const override {
        if (!expressions.empty()) throw std::invalid_argument("DropTempViewCommand has no Product expressions");
        return copy_with_children({});
    }
    bool same_parameters(const catalyst::LogicalPlan &plan) const override { return ident()->equals(*static_cast<const DropTempViewCommand &>(plan).ident()); }
    size_t parameter_hash() const override { return ident()->hash_code(); }
private:
    std::string identifier_json() const { return "{\"namespace\":" + table_description_detail::json(ident()->name_space()) + ",\"name\":" + quote_json(ident()->name()) + '}'; }
    catalyst::PlanningFields<NativeIdentifier> fields_;
};
} // namespace lemo::execution::command
