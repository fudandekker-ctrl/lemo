// Apache Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/query_execution.hpp"
#include "lemo/catalyst/util/case_insensitive_string_map.hpp"
namespace lemo::execution::datasources {
struct FileFormatFileStatus { std::string uri; int64_t size, modification_time_ms; };
// File metadata and scan capabilities.
class FileFormat : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const FileFormat>;
    // Native providers state their actual format family. The source's
    // Parquet/ORC eligibility must not be guessed from a diagnostic name.
    enum class Kind { Other, Parquet, Orc };
    virtual Kind kind() const { return Kind::Other; }
    virtual std::optional<std::string> short_name() const { return {}; }
    virtual std::optional<catalyst::PlanSchema> infer_schema(QueryExecutionSession::Ptr,
        const std::map<std::string,std::string> &,const std::vector<FileFormatFileStatus> &) const = 0;
    virtual bool support_batch(QueryExecutionSession::Ptr,const catalyst::PlanSchema &) const { return false; }
    virtual std::optional<std::vector<std::string>> vector_types(const catalyst::PlanSchema &,
        const catalyst::PlanSchema &,const sql::internal::SQLConf &) const { return {}; }
    virtual bool is_splitable(QueryExecutionSession::Ptr,const std::map<std::string,std::string> &,const std::string &) const { return false; }
    virtual std::vector<catalyst::StructField> metadata_schema_fields() const;
    PlanningBorrow<const catalyst::AttributeReference> create_file_metadata_col() const;
    inline static constexpr const char *metadata_name = "_metadata";
    inline static constexpr const char *file_path = "file_path";
    inline static constexpr const char *file_name = "file_name";
    inline static constexpr const char *file_size = "file_size";
    inline static constexpr const char *file_block_start = "file_block_start";
    inline static constexpr const char *file_block_length = "file_block_length";
    inline static constexpr const char *file_modification_time = "file_modification_time";
protected:
    explicit FileFormat(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
}
