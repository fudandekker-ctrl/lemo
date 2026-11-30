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
// Apache Spark 4.0.1 CreateNamespaceExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/catalyst/catalog/supports_namespaces.hpp"

namespace lemo::execution::datasources::v2 {
class CreateNamespaceExec final : public LeafV2CommandExec {
    using Namespace = std::vector<std::string>;
    using Properties = std::map<std::string, std::string>;
    struct GCArgs {
        PreparedOrigin origin;
        PreparedChildren children;
        PreparedSession session;
        std::tuple<cppgc::Member<const catalyst::SupportsNamespaces>, Namespace, bool> fields;
        std::tuple<Properties> properties;
    };
    friend struct catalyst::NodeFactory<CreateNamespaceExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr,
        PlanningBorrow<const catalyst::SupportsNamespaces>, Namespace, bool if_not_exists, Properties);
public:
    CreateNamespaceExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafV2CommandExec(access, std::move(args.children), std::move(args.origin), args.session),
          fields_(std::move(args.fields)), properties_(std::move(args.properties)) {}
    PlanningBorrow<const catalyst::SupportsNamespaces> catalog() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::vector<std::string> &namespace_parts() const { return fields_.get<1>(); }
    bool if_not_exists() const { return fields_.get<2>(); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "CreateNamespace"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override {
        LeafV2CommandExec::Trace(visitor); fields_.Trace(visitor); properties_.Trace(visitor);
    }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    CollectedPlanResult::Ptr run() const override;
private:
    // Source private var: not a public property, still part of the case-class
    // structural key and available for mutation only by this node's methods.
    const Properties &properties() const { return properties_.get<0>(); }
    std::string catalog_display_name() const;
    catalyst::PlanningFields<cppgc::Member<const catalyst::SupportsNamespaces>, Namespace, bool> fields_;
    mutable catalyst::PlanningFields<Properties> properties_;
};
} // namespace lemo::execution::datasources::v2
