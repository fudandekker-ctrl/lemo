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
// Apache Spark 4.0.1 SetCatalogAndNamespaceExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/catalyst/catalog/catalog_manager.hpp"

namespace lemo::execution::datasources::v2 {
class SetCatalogAndNamespaceExec final : public LeafV2CommandExec {
    using Namespace = std::vector<std::string>;
    struct GCArgs {
        PreparedOrigin origin;
        PreparedChildren children;
        PreparedSession session;
        std::tuple<cppgc::Member<const catalyst::CatalogManager>, std::optional<std::string>, std::optional<Namespace>> fields;
    };
    friend struct catalyst::NodeFactory<SetCatalogAndNamespaceExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr,
        PlanningBorrow<const catalyst::CatalogManager>, std::optional<std::string>, std::optional<Namespace>);
public:
    SetCatalogAndNamespaceExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafV2CommandExec(access, std::move(args.children), std::move(args.origin), args.session),
          fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::CatalogManager> catalog_manager() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::optional<std::string> &catalog_name() const { return fields_.get<1>(); }
    const std::optional<std::vector<std::string>> &namespace_parts() const { return fields_.get<2>(); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "SetCatalogAndNamespace"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafV2CommandExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    CollectedPlanResult::Ptr run() const override;
private:
    catalyst::PlanningFields<cppgc::Member<const catalyst::CatalogManager>, std::optional<std::string>, std::optional<Namespace>> fields_;
};
} // namespace lemo::execution::datasources::v2
