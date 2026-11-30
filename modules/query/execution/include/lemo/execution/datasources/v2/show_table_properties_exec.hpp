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
// Apache Spark 4.0.1 ShowTablePropertiesExec.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/catalyst/catalog/table.hpp"

namespace lemo::execution::datasources::v2 {
class ShowTablePropertiesExec final : public LeafV2CommandExec {
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    struct GCArgs {
        PreparedOrigin origin;
        PreparedChildren children;
        PreparedSession session;
        std::tuple<StoredOutput, cppgc::Member<const catalyst::Table>, std::string,
            std::optional<std::string>> fields;
    };
    friend struct catalyst::NodeFactory<ShowTablePropertiesExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, Attributes,
        PlanningBorrow<const catalyst::Table>, std::string table_name, std::optional<std::string> property_key);
public:
    ShowTablePropertiesExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafV2CommandExec(access, std::move(args.children), std::move(args.origin), args.session),
          fields_(std::move(args.fields)) {}
    Attributes output() const override {
        auto access = catalyst::CurrentAccess::get();
        return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<0>());
    }
    PlanningBorrow<const catalyst::Table> catalog_table() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    const std::string &table_name() const { return fields_.get<2>(); }
    const std::optional<std::string> &property_key() const { return fields_.get<3>(); }
    std::string node_name() const override { return "ShowTableProperties"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override {
        return {{"catalogTable", quote_json(catalog_table()->name())}, {"tableName", quote_json(table_name())},
            {"propertyKey", property_key() ? quote_json(*property_key()) : "null"}};
    }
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
    catalyst::PlanningFields<StoredOutput, cppgc::Member<const catalyst::Table>, std::string,
        std::optional<std::string>> fields_;
};
} // namespace lemo::execution::datasources::v2
