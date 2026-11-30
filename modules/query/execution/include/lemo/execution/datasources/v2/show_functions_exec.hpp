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
// Apache Spark 4.0.1 ShowFunctionsExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/catalyst/catalog/function_catalog.hpp"
namespace lemo::execution::datasources::v2 {
class ShowFunctionsExec final : public V2CommandExecNode<LeafExecNode> {
    using Shape = V2CommandExecNode<LeafExecNode>;
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Fields = catalyst::PlanningFields<StoredOutput, cppgc::Member<const catalyst::FunctionCatalog>,
        std::vector<std::string>, bool, bool, std::optional<std::string>>;
    struct GCArgs { GCBase base; PreparedSession session; Fields fields; };
    friend struct catalyst::NodeFactory<ShowFunctionsExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, Attributes,
        PlanningBorrow<const catalyst::FunctionCatalog>, std::vector<std::string>, bool, bool, std::optional<std::string>);
public:
    ShowFunctionsExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, args.session, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override {
        auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<0>());
    }
    PlanningBorrow<const catalyst::FunctionCatalog> catalog() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    const std::vector<std::string> &name_space() const { return fields_.get<2>(); }
    bool user_scope() const { return fields_.get<3>(); }
    bool system_scope() const { return fields_.get<4>(); }
    const std::optional<std::string> &pattern() const { return fields_.get<5>(); }
    std::string node_name() const override { return "ShowFunctions"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { const auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    CollectedPlanResult::Ptr run() const override;
private:
    std::vector<std::string> apply_pattern(const std::vector<std::string> &) const;
    const Fields fields_;
};
} // namespace lemo::execution::datasources::v2
