// Licensed under the Apache License, Version 2.0.
// V1Writes.scala, Spark 4.0.1, 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/execution/command/data_writing_command.hpp"
#include "lemo/catalyst/catalog/catalog_table.hpp"
#include "lemo/catalyst/plans/physical/partitioning.hpp"
#include "lemo/catalyst/rules/rule.hpp"
#include <map>

namespace lemo::execution::datasources {
class FileFormat;
class WriteFilesExecBase;
using WriteOptions = std::map<std::string, std::string>;
using TablePartitionSpec = std::map<std::string, std::string>;

// V1Writes.scala:31-62: six required metadata methods, no Product fields
// or default ordering. Concrete commands own descriptors and write admission.
class V1WriteCommand : public command::DataWritingCommand {
public:
    virtual PlanningBorrow<const FileFormat> file_format() const = 0;
    virtual Attributes partition_columns() const = 0;
    virtual const TablePartitionSpec &static_partitions() const = 0;
    virtual std::optional<catalyst::BucketSpec> bucket_spec() const = 0;
    virtual const WriteOptions &options() const = 0;
    virtual catalyst::SortOrder::Ordering required_ordering() const = 0;
protected:
    using command::DataWritingCommand::DataWritingCommand;
};

// Only construction of the exact source bucket expression crosses this native
// expression boundary. This role must not substitute DuckDB's hash family for
// Spark Murmur3/HashPartitioning or Hive's externally visible bucket protocol.
class V1BucketExpressionFactory : public PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const V1BucketExpressionFactory>;
    using Attributes = catalyst::LogicalPlan::Attributes;
    // Pmod(BitwiseAnd(HiveHash(columns), Literal(Int.MaxValue)), Literal(buckets)).
    virtual catalyst::Expression::Ptr hive_bucket_id(const Attributes &, int32_t buckets) const;
    // Actual HashPartitioning.partitionIdExpression, including source seed,
    // type/null semantics and positive modulo. The actual partitioning is kept.
    virtual catalyst::Expression::Ptr spark_bucket_id(PlanningBorrow<const catalyst::HashPartitioning>) const;
protected:
    explicit V1BucketExpressionFactory(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};

class WriterBucketSpec final : public PlanningHeapObject {
    struct GCArgs { cppgc::Member<const catalyst::Expression> expression; bool hive; };
    friend struct catalyst::NodeFactory<WriterBucketSpec>;
    static GCArgs prepare(PlanningOwnerAccess &, catalyst::Expression::Ptr, bool hive_compatible);
public:
    using Ptr = PlanningBorrow<const WriterBucketSpec>;
    WriterBucketSpec(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : PlanningHeapObject(access), expression_(args.expression), hive_(args.hive) {}
    catalyst::Expression::Ptr bucket_id_expression() const { return catalyst::CurrentAccess::get().local(expression_); }
    std::string file_name_prefix(int32_t bucket_id) const;
    bool hive_compatible() const { return hive_; }
    void Trace(cppgc::Visitor *visitor) const override { PlanningHeapObject::Trace(visitor); visitor->Trace(expression_); }
private:
    cppgc::Member<const catalyst::Expression> expression_;
    const bool hive_;
};

class V1WritesUtils final {
public:
    using Attributes = catalyst::LogicalPlan::Attributes;
    using Expressions = catalyst::Expression::Children;
    using NamedList = std::vector<PlanningBorrow<const catalyst::NamedExpression>>;
    static WriterBucketSpec::Ptr get_writer_bucket_spec(const std::optional<catalyst::BucketSpec> &,
        const Attributes &data_columns, const WriteOptions &, V1BucketExpressionFactory::Ptr = {});
    static Attributes get_bucket_sort_columns(const std::optional<catalyst::BucketSpec> &, const Attributes &data_columns);
    static catalyst::SortOrder::Ordering get_sort_order(const Attributes &output_columns,
        const Attributes &partition_columns, const std::optional<catalyst::BucketSpec> &, const WriteOptions &,
        int32_t num_static_partition_columns = 0, V1BucketExpressionFactory::Ptr = {});
    static NamedList convert_empty_to_null(const Attributes &output, const Attributes &partition_columns);
    static bool has_empty_to_null(const Expressions &);
    static bool is_ordering_matched(const Expressions &required_ordering, const catalyst::SortOrder::Ordering &output_ordering);
    static PlanningBorrow<const WriteFilesExecBase> get_write_files_opt(SparkPlan::Ptr child);
};

class V1Writes final : public catalyst::Rule<catalyst::LogicalPlan> {
    struct GCArgs { std::string name; };
    friend struct catalyst::NodeFactory<V1Writes>;
    static GCArgs prepare(PlanningOwnerAccess &) { return {"org.apache.spark.sql.execution.datasources.V1Writes"}; }
public:
    V1Writes(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)) {}
    Ptr apply(const Ptr &) const override;
private:
    static catalyst::LogicalPlan::Ptr prepare_query(PlanningBorrow<const V1WriteCommand>, catalyst::LogicalPlan::Ptr);
};
} // namespace lemo::execution::datasources
