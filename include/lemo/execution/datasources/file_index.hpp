// Apache Spark 4.0.1 FileIndex.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#pragma once
#include "lemo/execution/cache_manager.hpp"
#include "lemo/execution/datasources/file_format.hpp"
namespace lemo::execution::datasources {
// Filesystem-owned facts, not path-derived guesses or a second file registry.
struct FileStatusWithMetadata {
    std::string path;
    int64_t length = 0, modification_time_ms = 0;
    bool is_directory = false;
    std::map<std::string,duckdb::Value> metadata;
};
struct PartitionDirectory {
    // Partition constants are metadata supplied by the real index. They are
    // not business rows and do not constitute a Task I/O codec.
    std::vector<duckdb::Value> values;
    std::vector<FileStatusWithMetadata> files;
};
class FileIndex : public CacheFileIndex {
public:
    using Ptr = PlanningBorrow<const FileIndex>;
    using Expressions = catalyst::Expression::Children;
    using CacheFileIndex::root_paths;
    virtual std::vector<std::string> root_paths() const = 0;
    // partition_filters are guaranteed true for every returned partition;
    // data_filters are advisory and must still be evaluated by the engine.
    virtual std::vector<PartitionDirectory> list_files(const Expressions &partition_filters,
        const Expressions &data_filters) const = 0;
    virtual std::vector<std::string> input_files() const = 0;
    virtual int64_t size_in_bytes() const = 0;
    virtual catalyst::PlanSchema partition_schema() const = 0;
    virtual std::optional<int64_t> metadata_ops_time_ns() const { return {}; }
    virtual bool equals(const FileIndex &other) const { return this == &other; }
    virtual size_t hash_code() const { return std::hash<const void *>{}(this); }
    std::string to_string() const;
protected:
    explicit FileIndex(PlanningOwnerAccess &access) noexcept : CacheFileIndex(access) {}
};
// Native compilation/evaluation of file-constant metadata predicates. These
// managed roles remain on the planning owner, never in a Task closure. Actual
// metadata extraction (URI, native timestamp/type binding) belongs to the
// provider; the C++ runner does not recreate a row evaluator.
class FileMetadataPredicate : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const FileMetadataPredicate>;
    // SQL predicate NULL is a non-match. Standard constants must come from
    // the actual file status, not untrusted extra-metadata overrides. Keep the
    // input order/cardinality and do not perform filesystem discovery here.
    virtual std::vector<bool> matches(const std::vector<FileStatusWithMetadata> &) const = 0;
protected:
    explicit FileMetadataPredicate(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class FileMetadataPruningHost : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const FileMetadataPruningHost>;
    virtual FileMetadataPredicate::Ptr bind(catalyst::Expression::Ptr bound_predicate,
        const std::vector<std::string> &required_metadata_column_names) const = 0;
protected:
    explicit FileMetadataPruningHost(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class FilePruningRunner final : public PlanningHeapObject {
    using Fields = catalyst::PlanningFields<cppgc::Member<const catalyst::Expression>,
        std::vector<std::string>,cppgc::Member<const FileMetadataPredicate>>;
    struct GCArgs { Fields fields; };
    friend struct catalyst::NodeFactory<FilePruningRunner>;
    static GCArgs prepare(PlanningOwnerAccess &,const FileIndex::Expressions &,FileMetadataPruningHost::Ptr = {});
public:
    using Ptr = PlanningBorrow<const FilePruningRunner>;
    FilePruningRunner(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), fields_(std::move(args.fields)) {}
    catalyst::Expression::Ptr bound_filter_metadata_struct() const { return catalyst::CurrentAccess::get().local(fields_.get<0>()); }
    const std::vector<std::string> &required_metadata_column_names() const { return fields_.get<1>(); }
    PartitionDirectory prune(const PartitionDirectory &) const;
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); fields_.Trace(visitor); }
private:
    Fields fields_;
};
}

namespace lemo::catalyst {
template<> struct NativeQualification<execution::datasources::FileStatusWithMetadata> {
    using T = execution::datasources::FileStatusWithMetadata;
    static T prepare(T value) {
        for (auto &entry : value.metadata) entry.second = NativeQualification<duckdb::Value>::prepare(std::move(entry.second));
        return value;
    }
    static void validate(const T &value) {
        for (const auto &entry : value.metadata) NativeQualification<duckdb::Value>::validate(entry.second);
    }
};
template<> struct NativeQualification<execution::datasources::PartitionDirectory> {
    using T = execution::datasources::PartitionDirectory;
    static T prepare(T value) {
        for (auto &part : value.values) part = NativeQualification<duckdb::Value>::prepare(std::move(part));
        for (auto &file : value.files) file = NativeQualification<execution::datasources::FileStatusWithMetadata>::prepare(std::move(file));
        return value;
    }
    static void validate(const T &value) {
        for (const auto &part : value.values) NativeQualification<duckdb::Value>::validate(part);
        for (const auto &file : value.files) NativeQualification<execution::datasources::FileStatusWithMetadata>::validate(file);
    }
};
}
