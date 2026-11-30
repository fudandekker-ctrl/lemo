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
// Apache Spark 4.0.1 ShowCreateTableExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/catalyst/plans/logical/v2_resolution_plans.hpp"
namespace lemo::execution::datasources::v2 {
// Nominal transient source StringBuilder and Iterable[String] reference domains.
// No instances/operations or persistent planning payload are supplied here.
namespace ddl_runtime { class StringBuilder; class StringIterable; }
class ShowCreateTableExec final : public V2CommandExecNode<LeafExecNode> {
    using Shape = V2CommandExecNode<LeafExecNode>;
    using StoredOutput = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Fields = catalyst::PlanningFields<StoredOutput, cppgc::Member<const catalyst::ResolvedTable>>;
    struct GCArgs { GCBase base; PreparedSession session; Fields fields; };
    friend struct catalyst::NodeFactory<ShowCreateTableExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, Attributes,
        PlanningBorrow<const catalyst::ResolvedTable>);
public:
    ShowCreateTableExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Shape(access, args.session, std::move(args.base)), fields_(std::move(args.fields)) {}
    Attributes output() const override {
        auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredOutput>::read(access, fields_.get<0>());
    }
    PlanningBorrow<const catalyst::ResolvedTable> resolved_table() const { return catalyst::CurrentAccess::get().local(fields_.get<1>()); }
    std::string node_name() const override { return "ShowCreateTable"; }
    std::string arg_string(int32_t) const override { return resolved_table()->name(); }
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
    using Builder = std::shared_ptr<ddl_runtime::StringBuilder>;
    using Strings = std::shared_ptr<ddl_runtime::StringIterable>;
    using Options = catalyst::TableCatalog::Properties;
    void show_create_table(PlanningBorrow<const catalyst::ResolvedTable>, Builder) const;
    void show_table_data_columns(PlanningBorrow<const catalyst::Table>, Builder) const;
    void show_table_using(PlanningBorrow<const catalyst::Table>, Builder) const;
    void show_table_options(Builder, const Options &) const;
    void show_table_partitioning(PlanningBorrow<const catalyst::Table>, Builder) const;
    void show_table_location(PlanningBorrow<const catalyst::Table>, Builder) const;
    void show_table_properties(PlanningBorrow<const catalyst::Table>, Builder, const Options &) const;
    void show_table_comment(PlanningBorrow<const catalyst::Table>, Builder) const;
    void show_table_collation(PlanningBorrow<const catalyst::Table>, Builder) const;
    std::string concat_by_multi_lines(Strings) const;
    const Fields fields_;
};
} // namespace lemo::execution::datasources::v2
