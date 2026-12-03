// C++ translation of Spark 4.0.1 WriteFiles.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include "lemo/catalyst/plans/logical/logical_plan.hpp"
#include "lemo/execution/spark_plan.hpp"
#include "lemo/execution/datasources/file_format.hpp"
#include "lemo/execution/datasources/file_format_writer.hpp"
#include "lemo/catalyst/trees/planning_callable.hpp"
#include <map>

namespace lemo::catalyst {
// Exact existing catalog descriptor: scalar count and owned string vectors.
// No catalog, Session or external owner is retained by this native value.
template<> struct NativeQualification<BucketSpec> {
    static BucketSpec prepare(BucketSpec value) { return value; }
    static void validate(const BucketSpec &) noexcept {}
};
template<> struct FieldCodec<BucketSpec> {
    using Stored = QualifiedNative<BucketSpec>;
    static Stored store(PlanningOwnerAccess &, BucketSpec value) { return qualify_native(std::move(value)); }
};
template<> struct FieldRead<QualifiedNative<BucketSpec>> {
    using Local = BucketSpec;
    static Local read(PlanningOwnerAccess &, const QualifiedNative<BucketSpec> &value) { return value.get(); }
};
}
namespace lemo::execution {
// Owner-frame facade, exactly the three source fields. It is never captured
// in a native Task; FileFormatWriter::prepare_task freezes its actual roles.
class WriteFilesSpec final {
public:
    using ConcurrentOutputWriterSpecFunc = catalyst::PlanningClosure<
        std::optional<datasources::ConcurrentOutputWriterSpec>(SparkPlan::Ptr)>;
    WriteFilesSpec(datasources::WriteJobDescription::Ptr description_value,
            datasources::FileCommitProtocol::Ptr committer_value, ConcurrentOutputWriterSpecFunc concurrent_value)
        : description(std::move(description_value)), committer(std::move(committer_value)),
          concurrent_output_writer_spec_func(std::move(concurrent_value)) {
        if (!description || !committer || !concurrent_output_writer_spec_func)
            throw std::invalid_argument("WriteFilesSpec requires its description, committer and concurrent writer function");
    }
    const datasources::WriteJobDescription::Ptr description;
    const datasources::FileCommitProtocol::Ptr committer;
    const ConcurrentOutputWriterSpecFunc concurrent_output_writer_spec_func;
};
}
namespace lemo::execution::datasources {
using WriteFilesOptions = std::map<std::string,std::string>;
using TablePartitionSpec = std::map<std::string,std::string>;

class WriteFiles final : public catalyst::UnaryNode {
    using StoredAttributes = typename catalyst::FieldCodec<Attributes>::Stored;
    using StoredBucket = typename catalyst::FieldCodec<std::optional<catalyst::BucketSpec>>::Stored;
    struct GCArgs { PreparedOrigin origin; PreparedChildren children;
        std::tuple<cppgc::Member<const FileFormat>,StoredAttributes,StoredBucket,WriteFilesOptions,TablePartitionSpec> fields; };
    friend struct catalyst::NodeFactory<WriteFiles>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr child, FileFormat::Ptr,
        Attributes partition_columns, std::optional<catalyst::BucketSpec>, WriteFilesOptions, TablePartitionSpec);
public:
    WriteFiles(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : UnaryNode(access,std::move(args.origin),std::move(args.children)), fields_(std::move(args.fields)) {}
    Attributes output() const override { return child()->output(); }
    FileFormat::Ptr file_format() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    Attributes partition_columns() const {
        auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredAttributes>::read(access,fields_.get<1>());
    }
    std::optional<catalyst::BucketSpec> bucket_spec() const {
        auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredBucket>::read(access,fields_.get<2>());
    }
    const WriteFilesOptions &options() const { return fields_.get<3>(); }
    const TablePartitionSpec &static_partitions() const { return fields_.get<4>(); }
    std::string node_name() const override { return "WriteFiles"; }
    // Source stringArgs contains only the ordinary child, omitted by argString.
    std::string arg_string(int32_t) const override { return {}; }
    std::string code_arguments() const override;
    JsonFields json_fields() const override;
    void Trace(cppgc::Visitor *visitor) const override { UnaryNode::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto columns = partition_columns(); return {columns.begin(),columns.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const catalyst::LogicalPlan &) const override;
    size_t parameter_hash() const override;
private:
    catalyst::PlanningFields<cppgc::Member<const FileFormat>,StoredAttributes,StoredBucket,WriteFilesOptions,TablePartitionSpec> fields_;
};
class WriteFilesExecBase : public UnaryExecNode {
public:
    Attributes output() const override { return {}; }
protected:
    WriteFilesExecBase(PlanningOwnerAccess &access, GCBase &&base) noexcept : UnaryExecNode(access,std::move(base)) {}
    PlanningRDD::Ptr do_execute() const override;
};
class WriteFilesExec final : public WriteFilesExecBase {
    using StoredAttributes = typename catalyst::FieldCodec<Attributes>::Stored;
    using StoredBucket = typename catalyst::FieldCodec<std::optional<catalyst::BucketSpec>>::Stored;
    struct GCArgs { GCBase base;
        std::tuple<cppgc::Member<const FileFormat>,StoredAttributes,StoredBucket,WriteFilesOptions,TablePartitionSpec> fields; };
    friend struct catalyst::NodeFactory<WriteFilesExec>;
    static GCArgs prepare(PlanningOwnerAccess &, Ptr child, FileFormat::Ptr,
        Attributes partition_columns, std::optional<catalyst::BucketSpec>, WriteFilesOptions, TablePartitionSpec);
public:
    WriteFilesExec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : WriteFilesExecBase(access,std::move(args.base)), fields_(std::move(args.fields)) {}
    FileFormat::Ptr file_format() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    Attributes partition_columns() const {
        auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredAttributes>::read(access,fields_.get<1>());
    }
    std::optional<catalyst::BucketSpec> bucket_spec() const {
        auto access = catalyst::CurrentAccess::get(); return catalyst::FieldRead<StoredBucket>::read(access,fields_.get<2>());
    }
    const WriteFilesOptions &options() const { return fields_.get<3>(); }
    const TablePartitionSpec &static_partitions() const { return fields_.get<4>(); }
    std::string node_name() const override { return "WriteFiles"; }
    std::string arg_string(int32_t maximum) const override { return child()->simple_string(maximum); }
    std::string code_arguments() const override { return child()->as_code(); }
    JsonFields json_fields() const override { return {}; }
    void Trace(cppgc::Visitor *visitor) const override { WriteFilesExecBase::Trace(visitor); fields_.Trace(visitor); }
protected:
    Expressions expression_arguments() const override { auto columns = partition_columns(); return {columns.begin(),columns.end()}; }
    Ptr copy_with_children(Children) const override;
    Ptr copy_with_expressions(Expressions) const override;
    bool same_parameters(const SparkPlan &) const override;
    size_t parameter_hash() const override;
    WriteRDDPtr do_execute_write(const execution::WriteFilesSpec &) const override;
private:
    catalyst::PlanningFields<cppgc::Member<const FileFormat>,StoredAttributes,StoredBucket,WriteFilesOptions,TablePartitionSpec> fields_;
};
}
