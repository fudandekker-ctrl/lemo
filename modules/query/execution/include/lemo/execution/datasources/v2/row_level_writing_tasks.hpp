// Apache Spark 4.0.1 WriteToDataSourceV2Exec.scala:558-666.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/execution/datasources/v2/writing_spark_task.hpp"
#include "lemo/catalyst/util/row_level_projections.hpp"
#include <typeinfo>

namespace lemo::execution::datasources::v2 {
class DataAndMetadataWritingSparkTask final : public WritingSparkTask<lemo::connector::DataWriter<catalyst::InternalRow>> {
public:
    DataAndMetadataWritingSparkTask(catalyst::ProjectingInternalRow data, catalyst::ProjectingInternalRow metadata)
        : data_(catalyst::qualify_native(std::move(data))), metadata_(catalyst::qualify_native(std::move(metadata))) {}
    const catalyst::ProjectingInternalRow &data_proj() const { return data_.get(); }
    const catalyst::ProjectingInternalRow &metadata_proj() const { return metadata_.get(); }
protected:
    void write(std::shared_ptr<Writer>, JavaRowIterator) const override {
        throw std::logic_error("DataAndMetadataWritingSparkTask native WRITE/WRITE_WITH_METADATA execution is not installed");
    }
private:
    const catalyst::QualifiedNative<catalyst::ProjectingInternalRow> data_, metadata_;
};
class DeltaWritingSparkTask final : public WritingSparkTask<lemo::connector::DeltaWriter<catalyst::InternalRow>> {
public:
    explicit DeltaWritingSparkTask(catalyst::WriteDeltaProjections projections)
        : projections_(catalyst::qualify_native(std::move(projections))) {}
    const catalyst::WriteDeltaProjections &projections() const { return projections_.get(); }
protected:
    void write(std::shared_ptr<Writer>, JavaRowIterator) const override {
        throw std::logic_error("DeltaWritingSparkTask native DELETE/UPDATE/REINSERT/INSERT execution is not installed");
    }
private:
    const catalyst::QualifiedNative<catalyst::WriteDeltaProjections> projections_;
};
class DeltaWithMetadataWritingSparkTask final : public WritingSparkTask<lemo::connector::DeltaWriter<catalyst::InternalRow>> {
public:
    explicit DeltaWithMetadataWritingSparkTask(catalyst::WriteDeltaProjections projections)
        : projections_(catalyst::qualify_native(std::move(projections))) {}
    const catalyst::WriteDeltaProjections &projections() const { return projections_.get(); }
protected:
    void write(std::shared_ptr<Writer>, JavaRowIterator) const override {
        throw std::logic_error("DeltaWithMetadataWritingSparkTask native row-delta execution is not installed");
    }
private:
    const catalyst::QualifiedNative<catalyst::WriteDeltaProjections> projections_;
};
// Closed, immutable, graph-free source lazy writingTask value. A caller-supplied
// shared_ptr or arbitrary writer cannot be retained in a planning field.
class NativeWritingTaskLease final {
public:
    static NativeWritingTaskLease delta(const catalyst::WriteDeltaProjections &projections) {
        if (projections.metadata_projection)
            return NativeWritingTaskLease(std::make_shared<const DeltaWithMetadataWritingSparkTask>(projections));
        return NativeWritingTaskLease(std::make_shared<const DeltaWritingSparkTask>(projections));
    }
    AnyWritingSparkTask::Ptr get() const { return task_; }
    void validate() const {
        if (!task_ || (typeid(*task_) != typeid(DeltaWritingSparkTask) &&
                typeid(*task_) != typeid(DeltaWithMetadataWritingSparkTask)))
            throw std::logic_error("invalid native row-delta task lease");
    }
private:
    explicit NativeWritingTaskLease(AnyWritingSparkTask::Ptr task) : task_(std::move(task)) {}
    AnyWritingSparkTask::Ptr task_;
};
} // namespace lemo::execution::datasources::v2
namespace lemo::catalyst {
template<> struct NativeQualification<execution::datasources::v2::NativeWritingTaskLease> {
    using Value = execution::datasources::v2::NativeWritingTaskLease;
    static Value prepare(Value value) { value.validate(); return value; }
    static void validate(const Value &value) { value.validate(); }
};
} // namespace lemo::catalyst
