// Apache Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/datasources/file_commit_protocol.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
namespace lemo::execution::datasources {
class OutputWriterFactory : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const OutputWriterFactory>;
    // Actual native format identity, resolved by the Task's storage/engine owner.
    virtual std::string format_name() const = 0;
protected:
    explicit OutputWriterFactory(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
struct FileFormatFileStatus { std::string uri; int64_t size, modification_time_ms; };
// Common FileFormat contract. Concrete read/write kernels remain in DuckDB.
class FileFormat : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const FileFormat>;
    virtual std::optional<catalyst::PlanSchema> infer_schema(QueryExecutionSession::Ptr,
        const std::map<std::string,std::string> &,const std::vector<FileFormatFileStatus> &) const = 0;
    virtual OutputWriterFactory::Ptr prepare_write(QueryExecutionSession::Ptr,FileWriteJobContext &,
        const catalyst::CaseInsensitiveStringMap &,const catalyst::PlanSchema &) const = 0;
    virtual bool support_batch(QueryExecutionSession::Ptr,const catalyst::PlanSchema &) const { return false; }
    virtual std::optional<std::vector<std::string>> vector_types(const catalyst::PlanSchema &,
        const catalyst::PlanSchema &,const sql::internal::SQLConf &) const { return {}; }
    virtual bool is_splitable(QueryExecutionSession::Ptr,const std::map<std::string,std::string> &,const std::string &) const { return false; }
    virtual bool support_data_type(const duckdb::LogicalType &) const { return true; }
    virtual bool support_field_name(const std::string &) const { return true; }
    virtual bool allow_duplicated_column_names() const { return false; }
    // This writer-dependency package does not install FileFormat.scala's
    // buildReader/metadata extractors/TextBasedFileFormat scanner family.
    // Those remain with the actual scan owner; no JVM InternalRow/projection
    // kernel, fake reader or format-specific capability is installed here.
protected:
    explicit FileFormat(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
}
