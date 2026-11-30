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
// Spark 4.0.1 WriteToDataSourceV2Exec.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v2/v2_create_table_as_select_base_exec.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/catalog/staging_table_catalog.hpp"
#include "lemo/execution/datasources/v2/invalidate_table_cache_function3.hpp"
namespace lemo::execution::datasources::v2 {
class AtomicReplaceTableAsSelectExec final : public V2CreateTableAsSelectBaseExec {
public:
    using Partitioning = std::vector<PlanningBorrow<const catalyst::connector::Transform>>;
private:
    using StoredPartitioning = std::vector<cppgc::Member<const catalyst::connector::Transform>>;
    using IdentifierField = catalyst::QualifiedNative<std::shared_ptr<const catalyst::Identifier>>;
    using Fields = catalyst::PlanningFields<cppgc::Member<const catalyst::StagingTableCatalog>, IdentifierField, StoredPartitioning,
        cppgc::Member<const catalyst::LogicalPlan>, cppgc::Member<const catalyst::TableSpec>, catalyst::TableSpec::Properties, bool, cppgc::Member<const InvalidateTableCacheFunction3>, catalyst::TableSpec::Properties, catalyst::QualifiedNative<metric::SQLMetricMapLease>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; PreparedSession session; Fields fields; };
    friend struct catalyst::NodeFactory<AtomicReplaceTableAsSelectExec>;
    static GCArgs prepare(PlanningOwnerAccess &, QueryExecutionSession::Ptr, PlanningBorrow<const catalyst::StagingTableCatalog>,
        std::shared_ptr<const catalyst::Identifier>, Partitioning, catalyst::LogicalPlan::Ptr, catalyst::TableSpec::Ptr, catalyst::TableSpec::Properties, bool, InvalidateTableCacheFunction3::Ptr);
public:
    AtomicReplaceTableAsSelectExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V2CreateTableAsSelectBaseExec(access, std::move(args.children), std::move(args.origin), args.session), fields_(std::move(args.fields)) {}
    PlanningBorrow<const catalyst::StagingTableCatalog> catalog() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::shared_ptr<const catalyst::Identifier> &ident() const { return fields_.get<1>().get(); }
    Partitioning partitioning() const { auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredPartitioning>::read(access, fields_.get<2>()); }
    catalyst::LogicalPlan::Ptr query() const { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    catalyst::TableSpec::Ptr table_spec() const { return catalyst::CurrentAccess::get().local(fields_.get<4>()); }
    const catalyst::TableSpec::Properties &write_options() const { return fields_.get<5>(); }
    bool or_create() const { return fields_.get<6>(); }
    InvalidateTableCacheFunction3::Ptr invalidate_cache() const { return catalyst::CurrentAccess::get().local(fields_.get<7>()); }
    metric::SQLMetricMap metrics() const override { return fields_.get<9>().get().get(); }
    const catalyst::TableSpec::Properties &properties() const { return fields_.get<8>(); }
    std::string node_name() const override { return "AtomicReplaceTableAsSelect"; }
    std::string arg_string(int32_t) const override { return ident()->to_string() + (or_create() ? ", true" : ", false"); }
    std::string code_arguments() const override { return arg_string(25) + ',' + query()->as_code(); }
    JsonFields json_fields() const override { return {{"ident", quote_json(ident()->to_string())}, {"query", query()->to_json()}, {"orCreate", or_create() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *visitor) const override { V2CreateTableAsSelectBaseExec::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { return {}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    CollectedPlanResult::Ptr run() const override;
private:
    const Fields fields_;
};
} // namespace lemo::execution::datasources::v2
