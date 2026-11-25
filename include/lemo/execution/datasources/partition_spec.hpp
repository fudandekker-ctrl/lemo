// Spark 4.0.1 PartitioningUtils.scala metadata / parsePartitions mechanisms.
// Apache License 2.0. Native type inference and casts are actual engine services.
#pragma once
#include "lemo/execution/datasources/file_index.hpp"
namespace lemo::execution::datasources {
struct PartitionPath { std::vector<duckdb::Value> values; std::string path; };
struct PartitionSpec { catalyst::PlanSchema partition_columns; std::vector<PartitionPath> partitions; };
enum class PartitionInferenceCandidate { Integer, Long, IntegralDecimal, Double, Timestamp, Date };
class PartitionValueCastFailure : public std::runtime_error { public: using std::runtime_error::runtime_error; };
class PartitionValueCodec : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const PartitionValueCodec>;
    // Candidate order is owned by PartitioningUtils, not selected by provider.
    // None denotes a recoverable native parse rejection. Binding, cancellation
    // and engine/internal failures must propagate rather than infer VARCHAR.
    virtual std::optional<duckdb::LogicalType> infer_candidate(PartitionInferenceCandidate,
        const std::string &raw,const std::string &time_zone_id) const = 0;
    virtual duckdb::Value cast(const std::string &unescaped,const duckdb::LogicalType &,
        const std::string &time_zone_id) const = 0;
protected:
    explicit PartitionValueCodec(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class FileIndexProvider;
struct PartitionParseOptions {
    bool type_inference = true,case_sensitive = false,validate_partition_columns = true,ignore_invalid_partition_paths = false;
    std::string time_zone_id;
    std::optional<catalyst::PlanSchema> user_schema;
};
class PartitioningUtils {
public:
    static std::string unescape_path_name(const std::string &);
    static PartitionSpec parse_partitions(const std::vector<std::string> &paths,const std::vector<std::string> &base_paths,
        const PartitionParseOptions &,PlanningBorrow<const FileIndexProvider>);
};
}
namespace lemo::catalyst {
template<> struct NativeQualification<execution::datasources::PartitionSpec> {
    using T = execution::datasources::PartitionSpec;
    static T prepare(T value) {
        value.partition_columns = NativeQualification<PlanSchema>::prepare(std::move(value.partition_columns));
        for (auto &part : value.partitions) for (auto &v : part.values) v = NativeQualification<duckdb::Value>::prepare(std::move(v));
        return value;
    }
    static void validate(const T &value) {
        NativeQualification<PlanSchema>::validate(value.partition_columns);
        for (const auto &part : value.partitions) {
            if (part.values.size() != value.partition_columns.fields.size()) throw std::invalid_argument("partition metadata width mismatch");
            for (size_t i = 0; i < part.values.size(); ++i) {
                NativeQualification<duckdb::Value>::validate(part.values[i]);
                if (!part.values[i].type().EqualsIncludingCollation(value.partition_columns.fields[i].data_type))
                    throw std::invalid_argument("partition metadata type mismatch");
            }
        }
    }
};
}
