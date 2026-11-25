// Apache Spark 4.0.1 HadoopFsRelation.scala / PartitioningUtils.scala:591-617.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache License 2.0.
#pragma once
#include "lemo/execution/datasources/base_relation.hpp"
#include "lemo/execution/file_relation.hpp"
#include "lemo/execution/datasources/file_index.hpp"
#include "lemo/catalyst/catalog/catalog_table.hpp"
namespace lemo::execution::datasources {
struct HadoopFsRelationMetadata {
    catalyst::PlanSchema partition_schema, data_schema, schema;
    std::map<std::string,catalyst::StructField> overlapped_partition_columns;
    std::optional<catalyst::BucketSpec> bucket_spec;
    std::map<std::string,std::string> options;
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<execution::datasources::HadoopFsRelationMetadata> {
    using T = execution::datasources::HadoopFsRelationMetadata;
    static T prepare(T value) {
        value.partition_schema = NativeQualification<PlanSchema>::prepare(std::move(value.partition_schema));
        value.data_schema = NativeQualification<PlanSchema>::prepare(std::move(value.data_schema));
        value.schema = NativeQualification<PlanSchema>::prepare(std::move(value.schema));
        for (auto &entry : value.overlapped_partition_columns)
            entry.second = NativeQualification<StructField>::prepare(std::move(entry.second));
        return value;
    }
    static void validate(const T &value) {
        NativeQualification<PlanSchema>::validate(value.partition_schema);
        NativeQualification<PlanSchema>::validate(value.data_schema);
        NativeQualification<PlanSchema>::validate(value.schema);
        for (const auto &entry : value.overlapped_partition_columns) NativeQualification<StructField>::validate(entry.second);
    }
};
}
namespace lemo::execution::datasources {
// Source metadata container only: discovery, schema inference, permission
// checks, file selection and native readers remain with their actual providers.
class HadoopFsRelation final : public sql::sources::BaseRelation, public FileRelation {
    using Fields = catalyst::PlanningFields<cppgc::Member<const FileIndex>,
        catalyst::QualifiedNative<HadoopFsRelationMetadata>,cppgc::Member<const FileFormat>,
        cppgc::Member<const QueryExecutionSession>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<HadoopFsRelation>;
    static GCArgs prepare(PlanningOwnerAccess &, FileIndex::Ptr, catalyst::PlanSchema partition_schema,
        catalyst::PlanSchema data_schema, std::optional<catalyst::BucketSpec>, FileFormat::Ptr,
        std::map<std::string,std::string>, QueryExecutionSession::Ptr);
public:
    using Ptr = PlanningBorrow<const HadoopFsRelation>;
    HadoopFsRelation(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : BaseRelation(access), fields_(std::move(args.fields)) {}
    FileIndex::Ptr location() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    catalyst::PlanSchema partition_schema() const { return fields_.get<1>().get().partition_schema; }
    catalyst::PlanSchema data_schema() const { return fields_.get<1>().get().data_schema; }
    catalyst::PlanSchema schema() const override { return fields_.get<1>().get().schema; }
    std::map<std::string,catalyst::StructField> overlapped_partition_columns() const {
        return fields_.get<1>().get().overlapped_partition_columns;
    }
    std::optional<catalyst::BucketSpec> bucket_spec() const { return fields_.get<1>().get().bucket_spec; }
    const std::map<std::string,std::string> &options() const { return fields_.get<1>().get().options; }
    FileFormat::Ptr file_format() const { return catalyst::CurrentAccess::get().local(fields_.get<2>()); }
    QueryExecutionSession::Ptr spark_session() const override { return catalyst::CurrentAccess::get().local(fields_.get<3>()); }
    Ptr with_data_schema(catalyst::PlanSchema) const;
    int64_t size_in_bytes() const override;
    std::vector<std::string> input_files() const override { return location()->input_files(); }
    std::string to_string() const override;
    bool equals(const BaseRelation &) const override;
    size_t hash_code() const override;
    void Trace(cppgc::Visitor *visitor) const override { BaseRelation::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
}
