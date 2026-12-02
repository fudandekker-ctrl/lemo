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
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/catalyst/analysis/multi_instance_relation.hpp"
#include "lemo/catalyst/analysis/named_relation.hpp"
#include "lemo/catalyst/catalog/table.hpp"
#include "lemo/catalyst/catalog/catalog_plugin.hpp"
#include "lemo/catalyst/catalog/identifier.hpp"
#include "lemo/catalyst/catalog/function_catalog.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
namespace lemo::catalyst {
struct ScanStatistics;
class DataSourceV2RelationBase : public LeafNode, public MultiInstanceRelation, public NamedRelation {
protected:
    using TablePtr = PlanningBorrow<const Table>;
    using CatalogPtr = PlanningBorrow<const CatalogPlugin>;
    using IdPtr = std::shared_ptr<const Identifier>;
    using StoredOutput = std::vector<cppgc::Member<const Attribute>>;
    using NativeId = QualifiedNative<IdPtr>;
    using NativeOptions = QualifiedNative<std::unique_ptr<const CaseInsensitiveStringMap>>;
    struct BaseGCArgs {
        PreparedOrigin origin;
        LeafLike<LogicalPlan>::PreparedChildren children;
        std::tuple<cppgc::Member<const Table>, StoredOutput, cppgc::Member<const CatalogPlugin>, NativeId, NativeOptions> fields;
    };
    static BaseGCArgs prepare_base(PlanningOwnerAccess &, TablePtr, Attributes, CatalogPtr, IdPtr, CaseInsensitiveStringMap &&);
    DataSourceV2RelationBase(PlanningOwnerAccess &, BaseGCArgs &&) noexcept;
public:
    Attributes output() const override { auto access = CurrentAccess::get(); return FieldRead<StoredOutput>::read(access, fields_.get<1>()); }
    TablePtr table() const { auto access = CurrentAccess::get(); return access.local(fields_.get<0>()); }
    CatalogPtr catalog() const { auto access = CurrentAccess::get(); return access.local(fields_.get<2>()); }
    const IdPtr &identifier() const { return fields_.get<3>().get(); }
    const CaseInsensitiveStringMap &options() const { return *fields_.get<4>().get(); }
    PlanningBorrow<const FunctionCatalog> fun_catalog() const;
    std::string name() const override;
    bool skip_schema_resolution() const override;
    Statistics compute_stats(const StatisticsOptions &) const override;
    std::string simple_string(int32_t) const override;
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { LeafNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto attributes = output(); return {attributes.begin(), attributes.end()}; }
    bool same_parameters(const LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    PlanningFields<cppgc::Member<const Table>, StoredOutput, cppgc::Member<const CatalogPlugin>, NativeId, NativeOptions> fields_;
};
class DataSourceV2Relation final : public ExposesMetadataColumns<DataSourceV2RelationBase> {
    using Base = ExposesMetadataColumns<DataSourceV2RelationBase>;
    struct GCArgs { BaseGCArgs base; std::tuple<std::optional<StoredOutput>> metadata; };
    friend struct NodeFactory<DataSourceV2Relation>;
    static GCArgs prepare(PlanningOwnerAccess &access, TablePtr table, Attributes output, CatalogPtr catalog = {},
            IdPtr identifier = {}, CaseInsensitiveStringMap options = CaseInsensitiveStringMap{}) {
        return {prepare_base(access, std::move(table), std::move(output), std::move(catalog), std::move(identifier), std::move(options)), {std::nullopt}};
    }
public:
    DataSourceV2Relation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Base(access, std::move(args.base)), metadata_(std::move(args.metadata)) {}
    void Trace(cppgc::Visitor *visitor) const override { Base::Trace(visitor); metadata_.Trace(visitor); }
    static Statistics transform_v2_stats(const ScanStatistics &, std::optional<BigInt> default_row_count,
        int64_t default_size_in_bytes, const Attributes &output = {}, const std::optional<PlanSchema> &read_schema = {});
    static PlanningBorrow<const DataSourceV2Relation> create(PlanningOwnerAccess &, TablePtr,
        CatalogPtr = {}, IdPtr = {}, CaseInsensitiveStringMap = CaseInsensitiveStringMap{});
    Ptr new_instance() const override;
    Attributes metadata_output() const override;
    Ptr with_metadata_columns() const override;
    std::string node_name() const override { return "DataSourceV2Relation"; }
protected:
    Ptr copy_with_expressions(Expressions) const override;
    Ptr copy_with_children(Children) const override;
private:
    mutable PlanningFields<std::optional<StoredOutput>> metadata_;
};
} // namespace lemo::catalyst
