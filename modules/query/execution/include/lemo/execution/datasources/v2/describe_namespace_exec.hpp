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
// Apache Spark 4.0.1 DescribeNamespaceExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/catalyst/catalog/supports_namespaces.hpp"

namespace lemo::execution::datasources::v2 {
class DescribeNamespaceExec final : public LeafV2CommandExec {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Namespace = std::vector<std::string>;
    struct GCArgs {
        PreparedOrigin origin;
        PreparedChildren children;
        PreparedSession session;
        std::tuple<StoredOutput, cppgc::Member<const catalyst::SupportsNamespaces>, Namespace, bool> fields;
    };
    friend struct catalyst::NodeFactory<DescribeNamespaceExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, Attributes,
        PlanningBorrow<const catalyst::SupportsNamespaces>, Namespace, bool is_extended);
public:
    DescribeNamespaceExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafV2CommandExec(access, std::move(args.children), std::move(args.origin), args.session),
          fields_(std::move(args.fields)) {}
    Attributes output() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<0>());
    }
    PlanningBorrow<const catalyst::SupportsNamespaces> catalog() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    const std::vector<std::string> &namespace_parts() const { return fields_.get<2>(); }
    bool is_extended() const { return fields_.get<3>(); }
    std::string node_name() const override { return "DescribeNamespace"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafV2CommandExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override {
        const auto attributes = output();
        return {attributes.begin(), attributes.end()};
    }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    CollectedPlanResult::Ptr run() const override;
private:
    std::string catalog_display_name() const;
    catalyst::PlanningFields<StoredOutput, cppgc::Member<const catalyst::SupportsNamespaces>, Namespace, bool> fields_;
};
} // namespace lemo::execution::datasources::v2
