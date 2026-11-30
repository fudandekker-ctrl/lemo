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
// Spark 4.0.1 ReplaceTableExec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_command_exec.hpp"
#include "lemo/execution/datasources/v2/invalidate_table_cache_function3.hpp"
#include "lemo/catalyst/catalog/catalog_v2_util.hpp"
#include "lemo/catalyst/catalog/column_array.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
namespace lemo::execution::datasources::v2 {
class ReplaceTableExec final : public LeafV2CommandExec {
public:
    using Partitioning = std::vector<PlanningBorrow<const catalyst::connector::Transform>>;
private:
    using StoredPartitioning = std::vector<cppgc::Member<const catalyst::connector::Transform>>;
    using IdentifierField = catalyst::QualifiedNative<std::shared_ptr<const catalyst::Identifier>>;
    using Fields = catalyst::PlanningFields<cppgc::Member<const catalyst::TableCatalog>, IdentifierField,
        cppgc::Member<const catalyst::ColumnArray>, StoredPartitioning, cppgc::Member<const catalyst::TableSpec>, bool, cppgc::Member<const InvalidateTableCacheFunction3>, catalyst::TableSpec::Properties>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; Fields fields; };
    friend struct catalyst::NodeFactory<ReplaceTableExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, PlanningBorrow<const catalyst::TableCatalog>,
        std::shared_ptr<const catalyst::Identifier>, catalyst::ColumnArray::Ptr, Partitioning, catalyst::TableSpec::Ptr, bool, InvalidateTableCacheFunction3::Ptr);
public:
    ReplaceTableExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafV2CommandExec(access, std::move(args.children), std::move(args.origin), args.session), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::TableCatalog> catalog() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::shared_ptr<const catalyst::Identifier> &ident() const { return fields_.get<1>().get(); }
    catalyst::ColumnArray::Ptr columns() const { return catalyst::CurrentAccess::get().local(fields_.get<2>()); }
    Partitioning partitioning() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredPartitioning>::read(access, fields_.get<3>()); }
    catalyst::TableSpec::Ptr table_spec() const { return catalyst::CurrentAccess::get().local(fields_.get<4>()); }
    bool or_create() const { return fields_.get<5>(); }
    InvalidateTableCacheFunction3::Ptr invalidate_cache() const { return catalyst::CurrentAccess::get().local(fields_.get<6>()); }
    const catalyst::TableSpec::Properties &table_properties() const { return fields_.get<7>(); }
    Attributes output() const override { return {}; }
    std::string node_name() const override { return "ReplaceTable"; }
    std::string arg_string(int32_t) const override { return ident()->to_string() + ", columns=" + std::to_string(columns()->length()) + (or_create() ? ", true" : ", false"); }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"ident", quote_json(ident()->to_string())}, {"orCreate", or_create() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { LeafV2CommandExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    CollectedPlanResult::Ptr run() const override;
private:
    Fields fields_;
};
} // namespace lemo::execution::datasources::v2
