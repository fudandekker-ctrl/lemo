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
// C++ adaptation of Spark 4.0.1 DataSourceScanExec.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/spark_plan.hpp"
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
namespace lemo::execution { class FileSourceScanExec; }
namespace lemo::catalyst {
template<> struct NativeQualification<TableIdentifier> {
    static TableIdentifier prepare(TableIdentifier value) { return TableIdentifier(value.table, value.database, value.catalog); }
    static void validate(const TableIdentifier &value) { (void)TableIdentifier(value.table, value.database, value.catalog); }
};
}
namespace lemo::execution {
// Required native equivalents of HadoopFsRelation's immutable bucket metadata,
// actual Session and selectedPartitions/fileFormat facts. This role neither
// selects files nor executes rows. A production provider must authenticate the
// fixed file layout before claiming HashPartitioning to a Task backend.
class FileSourceScanRelation : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const FileSourceScanRelation>;
    virtual std::optional<catalyst::BucketSpec> bucket_spec() const = 0;
    virtual sql::internal::SQLConf::Ptr sql_conf() const = 0;
    virtual bool buckets_contain_single_file() const = 0;
    virtual bool supports_columnar(PlanningBorrow<const FileSourceScanExec>) const = 0;
protected:
    explicit FileSourceScanRelation(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
// Batch FileSourceScanLike/FileSourceScanExec planning fields. File selection,
// pruning, file-format readers and actual RDD construction require native
// providers; none are replaced by empty files or inferred bucket layout.
class FileSourceScanExec final : public LeafExecNode {
    using Attrs = catalyst::FieldCodec<Attributes>::Stored;
    using Exprs = catalyst::FieldCodec<Expressions>::Stored;
    using Buckets = catalyst::FieldCodec<std::optional<std::vector<int32_t>>>::Stored;
    using Identifier = catalyst::FieldCodec<std::optional<catalyst::QualifiedNative<catalyst::TableIdentifier>>>::Stored;
    using Fields = std::tuple<cppgc::Member<const FileSourceScanRelation>, Attrs, catalyst::QualifiedNative<catalyst::PlanSchema>,
        Exprs, Buckets, std::optional<int32_t>, Exprs, Identifier, bool>;
    struct GCArgs { GCBase base; Fields fields; };
    friend struct catalyst::NodeFactory<FileSourceScanExec>;
    static GCArgs prepare(PlanningOwnerAccess &, FileSourceScanRelation::Ptr, Attributes, catalyst::PlanSchema,
        Expressions = {}, std::optional<std::vector<int32_t>> = {}, std::optional<int32_t> = {}, Expressions = {},
        std::optional<catalyst::TableIdentifier> = {}, bool disable_bucketed_scan = false);
public:
    FileSourceScanExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : LeafExecNode(access, std::move(args.base)), fields_(std::move(args.fields)) {}
    FileSourceScanRelation::Ptr relation() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    Attributes output() const override;
    const catalyst::PlanSchema &required_schema() const { return fields_.get<2>().get(); }
    Expressions partition_filters() const;
    std::optional<std::vector<int32_t>> optional_bucket_set() const;
    std::optional<int32_t> optional_num_coalesced_buckets() const { return fields_.get<5>(); }
    Expressions data_filters() const;
    std::optional<catalyst::TableIdentifier> table_identifier() const;
    bool disable_bucketed_scan() const { return fields_.get<8>(); }
    bool bucketed_scan() const;
    Ptr with_bucket_options(std::optional<int32_t>, bool disable) const;
    catalyst::PartitioningPtr output_partitioning() const override;
    catalyst::SortOrder::Ordering output_ordering() const override;
    bool supports_columnar() const override { return relation()->supports_columnar(local_self<FileSourceScanExec>()); }
    std::string node_name() const override { return "FileSourceScan"; }
    std::string arg_string(int32_t) const override { return table_identifier() ? table_identifier()->quoted_string() : ""; }
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override { return {{"disableBucketedScan", disable_bucketed_scan() ? "true" : "false"}}; }
    void Trace(cppgc::Visitor *) const override;
protected:
    Expressions expression_arguments() const override;
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    PlanningRDD::Ptr do_execute() const override;
    PlanningRDD::Ptr do_execute_columnar() const override;
private:
    void initialize_properties() const;
    catalyst::PlanningFields<cppgc::Member<const FileSourceScanRelation>, Attrs, catalyst::QualifiedNative<catalyst::PlanSchema>,
        Exprs, Buckets, std::optional<int32_t>, Exprs, Identifier, bool> fields_;
    mutable std::optional<bool> bucketed_;
    mutable cppgc::Member<const catalyst::Partitioning> partitioning_;
    mutable std::vector<cppgc::Member<const catalyst::SortOrder>> ordering_;
};
} // namespace lemo::execution
