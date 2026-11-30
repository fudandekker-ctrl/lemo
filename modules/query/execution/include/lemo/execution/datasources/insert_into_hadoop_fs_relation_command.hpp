// Licensed under the Apache License, Version 2.0.
// Spark 4.0.1 InsertIntoHadoopFsRelationCommand.scala,
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/datasources/v1_writes.hpp"
#include "lemo/execution/datasources/write_files.hpp"
#include "lemo/execution/datasources/file_format_writer.hpp"
#include "lemo/execution/cache_manager.hpp"
#include "lemo/catalyst/catalog/planning_native_catalog_table.hpp"
#include "lemo/sql/save_mode.hpp"

namespace lemo::execution::datasources {
// Exact projection of the CatalogTablePartition fields used by this command;
// the actual Session catalog continues to own partition metadata.
struct InsertCatalogPartition {
    TablePartitionSpec spec;
    std::string location;
};
class InsertFileSystem : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const InsertFileSystem>;
    virtual std::string qualify(const std::string &path) const = 0;
    virtual std::string suffix(const std::string &path, const std::string &suffix) const = 0;
    virtual bool exists(const std::string &path) const = 0;
    virtual QualifiedCachePath qualified_cache_path(const std::string &path) const = 0;
protected:
    explicit InsertFileSystem(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
// Session/filesystem/catalog adapters only. SaveMode, overwrite scope, delete /
// write / refresh order remain in the source command. This is not an Iceberg
// write adapter: no implicit conversion of directory/catalog operations into
// an independent table's snapshot commit is allowed.
class InsertIntoHadoopFsRelationHost : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const InsertIntoHadoopFsRelationHost>;
    using SessionPtr = QueryExecutionSession::Ptr;
    // Validate the actual synchronous driver, filesystem/catalog capabilities
    // and deferred-commit adapter before deleting directories or changing
    // metadata. Unsupported transaction/table targets must fail here; this
    // method may not finalize a job, select Attempts or create commit state.
    virtual void require_compatible_driver_scope(SessionPtr) const = 0;
    virtual void check_column_name_duplication(const std::vector<std::string> &, bool case_sensitive) const = 0;
    virtual void check_no_collations_in_map_keys(const catalyst::PlanSchema &) const = 0;
    virtual FileWriteJobContext hadoop_conf_with_options(SessionPtr, const WriteOptions &) const = 0;
    virtual InsertFileSystem::Ptr filesystem(const std::string &output_path, const FileWriteJobContext &) const = 0;
    virtual std::string new_job_id() const = 0;
    // Resolve the registered C++ implementation before returning an actual
    // committer. A JVM default class name does not authorize JVM loading or
    // a second metadata commit authority.
    virtual FileCommitProtocol::Ptr instantiate_committer(SessionPtr, const std::string &class_name,
        const std::string &job_id, const std::string &output_path, bool dynamic_partition_overwrite) const = 0;
    virtual bool delete_with_job(FileCommitProtocol::Ptr, InsertFileSystem::Ptr,
        const std::string &path, bool recursive) const = 0;
    virtual std::string staging_directory(const std::string &output_path, const std::string &job_id) const = 0;
    virtual FileFormatWriterRuntime::Ptr writer_runtime(SessionPtr) const = 0;
    virtual V1BucketExpressionFactory::Ptr bucket_expression_factory() const { return {}; }
    virtual std::vector<InsertCatalogPartition> list_partitions(SessionPtr, const catalyst::CatalogTable &,
        const TablePartitionSpec &static_spec) const = 0;
    virtual std::string partition_path_component(const std::string &name, const std::string &value) const = 0;
    virtual std::string partition_path_fragment(const TablePartitionSpec &,
        const std::vector<std::string> &ordered_partition_names) const = 0;
    virtual TablePartitionSpec parse_partition_path_fragment(const std::string &) const = 0;
    virtual void add_partitions(SessionPtr, const catalyst::TableIdentifier &,
        const std::vector<TablePartitionSpec> &, bool if_not_exists) const = 0;
    virtual void drop_partitions(SessionPtr, const catalyst::TableIdentifier &,
        const std::vector<TablePartitionSpec> &, bool if_exists, bool purge, bool retain_data) const = 0;
    virtual void update_table_stats(SessionPtr, const catalyst::CatalogTable &) const = 0;
    virtual CollectedPlanResult::Ptr empty_command_result() const = 0;
protected:
    explicit InsertIntoHadoopFsRelationHost(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};

class InsertIntoHadoopFsRelationCommand final : public V1WriteCommand {
    using StoredAttributes = std::vector<cppgc::Member<const catalyst::Attribute>>;
    using Fields = catalyst::PlanningFields<std::string, TablePartitionSpec, bool, StoredAttributes,
        std::optional<catalyst::QualifiedNative<catalyst::BucketSpec>>, cppgc::Member<const FileFormat>,
        WriteOptions, sql::SaveMode, std::optional<catalyst::QualifiedNative<catalyst::CatalogTable>>,
        cppgc::Member<const CacheFileIndex>, std::vector<std::string>, cppgc::Member<const InsertIntoHadoopFsRelationHost>>;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children; Fields fields; };
    friend struct catalyst::NodeFactory<InsertIntoHadoopFsRelationCommand>;
    static GCArgs prepare(PlanningOwnerAccess &, std::string output_path, TablePartitionSpec,
        bool if_partition_not_exists, Attributes partition_columns, std::optional<catalyst::BucketSpec>, FileFormat::Ptr,
        WriteOptions, catalyst::LogicalPlan::Ptr query, sql::SaveMode, std::optional<catalyst::CatalogTable>,
        CacheFileIndex::Ptr, std::vector<std::string> output_column_names, InsertIntoHadoopFsRelationHost::Ptr = {});
public:
    using Ptr = PlanningBorrow<const InsertIntoHadoopFsRelationCommand>;
    InsertIntoHadoopFsRelationCommand(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : V1WriteCommand(access, std::move(args.origin), std::move(args.children)), fields_(std::move(args.fields)) {}
    const std::string &output_path() const { return fields_.get<0>(); }
    const TablePartitionSpec &static_partitions() const override { return fields_.get<1>(); }
    bool if_partition_not_exists() const { return fields_.get<2>(); }
    Attributes partition_columns() const override;
    std::optional<catalyst::BucketSpec> bucket_spec() const override;
    FileFormat::Ptr file_format() const override { return catalyst::CurrentAccess::get().local(fields_.get<5>()); }
    const WriteOptions &options() const override { return fields_.get<6>(); }
    sql::SaveMode mode() const { return fields_.get<7>(); }
    std::optional<catalyst::CatalogTable> catalog_table() const;
    CacheFileIndex::Ptr file_index() const { return catalyst::CurrentAccess::get().local(fields_.get<9>()); }
    std::vector<std::string> output_column_names() const override { return fields_.get<10>(); }
    InsertIntoHadoopFsRelationHost::Ptr host() const { return catalyst::CurrentAccess::get().local(fields_.get<11>()); }
    bool dynamic_partition_overwrite() const;
    catalyst::SortOrder::Ordering required_ordering() const override;
    CollectedPlanResult::Ptr run(QueryExecutionSession::Ptr, SparkPlan::Ptr) const override;
    std::string node_name() const override { return "InsertIntoHadoopFsRelationCommand"; }
    std::string arg_string(int32_t) const override;
    std::string code_arguments() const override { return arg_string(25); }
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { V1WriteCommand::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override;
    catalyst::LogicalPlan::Ptr copy_with_children(Children) const override;
    catalyst::LogicalPlan::Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const catalyst::LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    std::map<TablePartitionSpec, std::string> custom_partition_locations(InsertFileSystem::Ptr,
        const catalyst::CatalogTable &, const std::string &qualified_output,
        const std::vector<InsertCatalogPartition> &) const;
    void delete_matching_partitions(InsertFileSystem::Ptr, const std::string &qualified_output,
        const std::map<TablePartitionSpec, std::string> &, FileCommitProtocol::Ptr) const;
    Fields fields_;
    mutable std::optional<bool> dynamic_partition_overwrite_;
    mutable std::recursive_mutex dynamic_overwrite_mutex_;
};
} // namespace lemo::execution::datasources
