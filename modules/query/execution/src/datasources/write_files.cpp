// C++ translation of Spark 4.0.1 WriteFiles.scala, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
// Licensed under the Apache License, Version 2.0.
#include "lemo/execution/datasources/write_files.hpp"
#include "lemo/execution/datasources/file_format_writer.hpp"
#include "lemo/catalyst/analysis/analysis_exception.hpp"
#include "lemo/catalyst/plans/logical/catalog_metadata_description.hpp"
#include "lemo/sql/internal/sql_conf.hpp"
#include "lemo/rdd/dependency.hpp"
#include "lemo/common/native_batch_iterator.hpp"
#include <utility>
#include <algorithm>
#include <stdexcept>

namespace lemo::execution::datasources {
namespace c = catalyst;
namespace {
using Attributes = SparkPlan::Attributes;
Attributes require_attributes(const SparkPlan::Expressions &expressions) {
    auto access = c::CurrentAccess::get(); Attributes result;
    for (const auto &expression : expressions) {
        const auto attribute = access.cast<const c::Attribute>(expression);
        if (!attribute) throw std::invalid_argument("WriteFiles partition columns require Attributes");
        result.push_back(attribute);
    }
    return result;
}
bool same_columns(const Attributes &left, const Attributes &right) {
    if (left.size() != right.size()) return false;
    for (size_t i = 0; i < left.size(); ++i) if (!left[i]->fast_equals(*right[i])) return false;
    return true;
}
size_t mix(size_t hash, const std::string &value) { return hash * 31U + std::hash<std::string>{}(value); }
size_t fields_hash(FileFormat::Ptr format, const Attributes &columns,
        const std::optional<c::BucketSpec> &bucket, const WriteFilesOptions &options, const TablePartitionSpec &partitions) {
    size_t hash = c::CurrentAccess::get().identity_hash(format);
    for (const auto &column : columns) hash = hash * 31U + column->hash_code();
    if (bucket) {
        hash = hash * 31U + std::hash<int32_t>{}(bucket->num_buckets);
        for (const auto &name : bucket->bucket_column_names) hash = mix(hash,name);
        for (const auto &name : bucket->sort_column_names) hash = mix(hash,name);
    }
    for (const auto &item : options) hash = mix(mix(hash,item.first),item.second);
    for (const auto &item : partitions) hash = mix(mix(hash,item.first),item.second);
    return hash;
}

// Compiler diagnostics for the logical Product only; no provider callbacks,
// task values or transport/row serialization.
std::string logical_columns_code(const Attributes &columns) {
    std::string result = "[";
    for (const auto &column : columns) { if (result.size() > 1) result += ','; result += column->as_code(); }
    return result + ']';
}
std::string logical_columns_json(const Attributes &columns) {
    std::string result = "[";
    for (const auto &column : columns) { if (result.size() > 1) result += ','; result += column->to_json(); }
    return result + ']';
}
std::string logical_bucket_code(const std::optional<c::BucketSpec> &bucket) {
    if (!bucket) return "None";
    using c::catalog_metadata_description::strings;
    return "Some(BucketSpec(" + std::to_string(bucket->num_buckets) + ',' +
        strings(bucket->bucket_column_names) + ',' + strings(bucket->sort_column_names) + "))";
}
std::string source_bucket_names_json(const std::vector<std::string> &names) {
    // TreeNode.parseToJson: empty Seq => JArray; nonempty Seq[String] =>
    // a quoted truncatedString using the current global maxToStringFields.
    if (names.empty()) return "[]";
    const auto maximum = sql::internal::SQLConf::get()->max_to_string_fields();
    const auto count = std::min(names.size(), c::diagnostic_field_count(maximum));
    std::string text = "[";
    for (size_t i = 0; i < count; ++i) { if (i) text += ", "; text += names[i]; }
    if (c::diagnostic_fields_truncated(names.size(), maximum)) {
        if (count) text += ", ";
        text += "... " + std::to_string(names.size() - count) + " more fields";
    }
    return c::AnyTreeNode::quote_json(text + ']');
}
std::string logical_bucket_json(const std::optional<c::BucketSpec> &bucket) {
    if (!bucket) return "null";
    using c::catalog_metadata_description::object;
    return object({{"product-class", c::AnyTreeNode::quote_json("org.apache.spark.sql.catalyst.catalog.BucketSpec")},
        {"numBuckets", std::to_string(bucket->num_buckets)},
        {"bucketColumnNames", source_bucket_names_json(bucket->bucket_column_names)},
        {"sortColumnNames", source_bucket_names_json(bucket->sort_column_names)}});
}
}
namespace write_files_detail {
namespace d = duckdb;
using BatchRDD = rdd::RDD<d::DataChunk>;
using CommitRDD = rdd::RDD<connector::WriterCommitMessage>;
class EmptyIterator final : public Iterator<d::DataChunk> {
public:
    bool has_next() override { return false; }
    std::shared_ptr<d::DataChunk> next() override { throw std::out_of_range("empty write input iterator"); }
};
class EmptyPartition final : public rdd::Partition {
public:
    int32_t index() const override { return 0; }
};
// SPARK-23271: a real parallelize(empty,1) RDD, not a zero-partition
// placeholder. Its compute supplies one metadata-producing write Task.
class EmptyInputRDD final : public BatchRDD {
public:
    explicit EmptyInputRDD(std::shared_ptr<SparkContext> context)
        : BatchRDD(std::move(context),{}), partition_(std::make_shared<EmptyPartition>()) {}
    IteratorPtr compute(const rdd::Partition &partition, TaskContext &context) const override {
        if (&partition != partition_.get()) throw std::invalid_argument("empty write RDD received a foreign partition");
        context.kill_task_if_interrupted();
        return std::make_shared<EmptyIterator>();
    }
    std::string formatted_class_name() const override { return "WriteFilesEmptyInputRDD"; }
protected:
    Partitions get_partitions() const override { return {partition_}; }
private:
    const rdd::Partition::Ptr partition_;
};
// A Task-local native iterator adapter. It owns the original batch iterator,
// never a planning view, root, row codec, SQL evaluator or mutable query graph.
class BatchIterator final : public NativeBatchIterator {
public:
    explicit BatchIterator(BatchRDD::IteratorPtr iterator) : iterator_(std::move(iterator)) {
        if (!iterator_) throw std::invalid_argument("write Task requires its actual input iterator");
    }
    bool has_next() override { return iterator_ && iterator_->has_next(); }
    std::shared_ptr<d::DataChunk> next() override {
        if (!iterator_) throw std::logic_error("closed write Task input iterator");
        return iterator_->next();
    }
    void close() override { iterator_.reset(); }
private:
    BatchRDD::IteratorPtr iterator_;
};
class CommitIterator final : public Iterator<connector::WriterCommitMessage> {
public:
    explicit CommitIterator(std::shared_ptr<connector::WriterCommitMessage> message) : message_(std::move(message)) {
        if (!message_) throw std::logic_error("FileFormatWriter returned no actual WriterCommitMessage");
    }
    bool has_next() override { return bool(message_); }
    std::shared_ptr<connector::WriterCommitMessage> next() override {
        if (!message_) throw std::out_of_range("write Task commit iterator exhausted");
        return std::exchange(message_,{});
    }
private:
    std::shared_ptr<connector::WriterCommitMessage> message_;
};
class WriteTaskRDD final : public CommitRDD {
public:
    WriteTaskRDD(std::shared_ptr<BatchRDD> parent, NativeWriteTaskRole task)
        : CommitRDD(parent), parent_(std::move(parent)), task_(std::move(task)) {}
    IteratorPtr compute(const rdd::Partition &partition, TaskContext &context) const override {
        const auto partitions = parent_->partitions();
        const auto index = partition.index();
        if (index < 0 || size_t(index) >= partitions->size() || partitions->at(size_t(index)).get() != &partition)
            throw std::invalid_argument("write Task RDD received a foreign parent partition");
        context.kill_task_if_interrupted();
        const auto input = std::make_shared<BatchIterator>(parent_->iterator(partition,context));
        // The closed FileFormatWriter role obtains source stage/partition and
        // taskAttemptId.toInt & Int.MaxValue, or the certified native execution
        // identity. Never invent a SourceTaskContext for a native Task.
        TaskContextScope active(context.shared_from_this());
        auto message = task_.execute_task(context,input);
        return std::make_shared<CommitIterator>(std::move(message));
    }
    std::string formatted_class_name() const override { return "WriteFilesTaskRDD"; }
protected:
    Partitions get_partitions() const override { return *parent_->partitions(); }
private:
    const std::shared_ptr<BatchRDD> parent_;
    const NativeWriteTaskRole task_;
};
} // namespace write_files_detail
WriteFiles::GCArgs WriteFiles::prepare(PlanningOwnerAccess &access, Ptr child, FileFormat::Ptr format,
        Attributes columns, std::optional<c::BucketSpec> bucket, WriteFilesOptions options, TablePartitionSpec partitions) {
    if (!child || !format) throw std::invalid_argument("WriteFiles requires its actual child and FileFormat");
    for (const auto &column : columns) if (!column) throw std::invalid_argument("WriteFiles requires actual partition Attributes");
    return {capture_origin(),prepare_children(access,{child}),{access.member(format),
        c::FieldCodec<Attributes>::store(access,columns),c::FieldCodec<std::optional<c::BucketSpec>>::store(access,bucket),
        std::move(options),std::move(partitions)}};
}
std::string WriteFiles::code_arguments() const {
    const auto child_code = child()->as_code();
    const auto format_code = "FileFormat@" + std::to_string(c::CurrentAccess::get().identity_hash(file_format()));
    const auto columns = logical_columns_code(partition_columns());
    const auto bucket = logical_bucket_code(bucket_spec());
    return child_code + ',' + format_code + ',' + columns + ',' + bucket + ',' +
        c::catalog_metadata_description::properties(options()) + ',' +
        c::catalog_metadata_description::properties(static_partitions());
}
WriteFiles::JsonFields WriteFiles::json_fields() const {
    // FileFormat is opaque in the native descriptor; source Map fields are
    // JNull even when empty. Do not invoke a writer or format describer here.
    return {{"child", child()->to_json()}, {"fileFormat", "null"},
        {"partitionColumns", logical_columns_json(partition_columns())},
        {"bucketSpec", logical_bucket_json(bucket_spec())}, {"options", "null"}, {"staticPartitions", "null"}};
}
c::LogicalPlan::Ptr WriteFiles::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("WriteFiles requires exactly one logical child");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<WriteFiles>::make(access,children[0],file_format(),partition_columns(),bucket_spec(),options(),static_partitions());
}
c::LogicalPlan::Ptr WriteFiles::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != partition_columns().size()) throw std::invalid_argument("WriteFiles partition column arity changed");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<WriteFiles>::make(access,child(),file_format(),require_attributes(expressions),bucket_spec(),options(),static_partitions());
}
bool WriteFiles::same_parameters(const c::LogicalPlan &plan) const {
    const auto &other = static_cast<const WriteFiles &>(plan);
    return c::CurrentAccess::get().same_identity(file_format(),other.file_format()) &&
        same_columns(partition_columns(),other.partition_columns()) && bucket_spec() == other.bucket_spec() &&
        options() == other.options() && static_partitions() == other.static_partitions();
}
size_t WriteFiles::parameter_hash() const { return fields_hash(file_format(),partition_columns(),bucket_spec(),options(),static_partitions()); }
PlanningRDD::Ptr WriteFilesExecBase::do_execute() const {
    throw c::CatalystInternalError(node_name() + " does not support doExecute",origin());
}
WriteFilesExec::GCArgs WriteFilesExec::prepare(PlanningOwnerAccess &access, Ptr child, FileFormat::Ptr format,
        Attributes columns, std::optional<c::BucketSpec> bucket, WriteFilesOptions options, TablePartitionSpec partitions) {
    if (!child || !format) throw std::invalid_argument("WriteFilesExec requires its actual child and FileFormat");
    for (const auto &column : columns) if (!column) throw std::invalid_argument("WriteFilesExec requires actual partition Attributes");
    return {prepare_base(access,child),{access.member(format),c::FieldCodec<Attributes>::store(access,columns),
        c::FieldCodec<std::optional<c::BucketSpec>>::store(access,bucket),std::move(options),std::move(partitions)}};
}
SparkPlan::Ptr WriteFilesExec::copy_with_children(Children children) const {
    if (children.size() != 1) throw std::invalid_argument("WriteFilesExec requires exactly one physical child");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<WriteFilesExec>::make(access,children[0],file_format(),partition_columns(),bucket_spec(),options(),static_partitions());
}
SparkPlan::Ptr WriteFilesExec::copy_with_expressions(Expressions expressions) const {
    if (expressions.size() != partition_columns().size()) throw std::invalid_argument("WriteFilesExec partition column arity changed");
    auto access = c::CurrentAccess::get();
    return c::NodeFactory<WriteFilesExec>::make(access,child(),file_format(),require_attributes(expressions),bucket_spec(),options(),static_partitions());
}
bool WriteFilesExec::same_parameters(const SparkPlan &plan) const {
    const auto &other = static_cast<const WriteFilesExec &>(plan);
    return c::CurrentAccess::get().same_identity(file_format(),other.file_format()) &&
        same_columns(partition_columns(),other.partition_columns()) && bucket_spec() == other.bucket_spec() &&
        options() == other.options() && static_partitions() == other.static_partitions();
}
size_t WriteFilesExec::parameter_hash() const { return fields_hash(file_format(),partition_columns(),bucket_spec(),options(),static_partitions()); }
SparkPlan::WriteRDDPtr WriteFilesExec::do_execute_write(const execution::WriteFilesSpec &spec) const {
    auto access = c::CurrentAccess::get();
    const auto input = child()->execute();
    if (!input) throw std::logic_error("WriteFilesExec child returned no actual input RDD");
    // Seal all planning work before the native RDD is retained by Task compute.
    // No Task closure may call this owner to obtain its data or compile a plan.
    seal_native_rdd_compute(input);
    auto rdd = input->core();
    if (!rdd) throw std::logic_error("WriteFilesExec child has no actual native RDD core");
    if (rdd->partitions()->empty())
        rdd = std::make_shared<write_files_detail::EmptyInputRDD>(rdd->context());
    // Preserve source evaluation order and cardinality: one concurrent spec,
    // then one job tracker ID, shared unchanged by all actual task attempts.
    const auto concurrent = spec.concurrent_output_writer_spec_func(child());
    const auto description = spec.description;
    const auto committer = spec.committer;
    const auto runtime = description->runtime();
    if (!runtime) throw std::logic_error("WriteFilesExec requires its actual FileFormatWriter runtime");
    auto job_tracker_id = runtime->create_job_tracker_id();
    auto task = FileFormatWriter::prepare_task(access,description,committer,concurrent,std::move(job_tracker_id));
    return std::make_shared<write_files_detail::WriteTaskRDD>(std::move(rdd),std::move(task));
}
} // namespace lemo::execution::datasources
