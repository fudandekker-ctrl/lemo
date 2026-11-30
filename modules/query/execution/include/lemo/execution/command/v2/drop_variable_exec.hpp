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
// Spark 4.0.1 command/v2/DropVariableExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/catalyst/errors/data_type_errors_base.hpp"
namespace lemo::execution::command::v2 {
class DropVariableExec final : public datasources::v2::LeafV2CommandExec, public sql::errors::DataTypeErrorsBase {
    using Shape = datasources::v2::LeafV2CommandExec;
    struct GCArgs {
        PreparedOrigin origin; PreparedChildren children; PreparedSession session;
        std::tuple<std::string, bool> fields;
    };
    friend struct catalyst::NodeFactory<DropVariableExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, std::string name, bool if_exists);
public:
    DropVariableExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, std::move(args.children), std::move(args.origin), args.session), fields_(std::move(args.fields)) {}
    const std::string &name() const { return fields_.get<0>(); }
    bool if_exists() const { return fields_.get<1>(); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "DropVariable"; }
    std::string arg_string(int32_t) const override { return name() + (if_exists() ? ", true" : ", false"); }
    std::string code_arguments() const override { return quote_json(name()) + (if_exists() ? ",true" : ",false"); }
    JsonFields json_fields() const override { return {{"name", quote_json(name())}, {"ifExists", if_exists() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { Shape::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    CollectedPlanResult::Ptr run() const override;
private:
    catalyst::PlanningFields<std::string, bool> fields_;
};
} // namespace lemo::execution::command::v2
