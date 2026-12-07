// Spark 4.0.1 RowLevelOperation/SupportsDelta/RowLevelOperation{Info,Builder}, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/connector/write/delta_write_builder.hpp"
#include "lemo/catalyst/connector/write/logical_write_info.hpp"
#include "lemo/catalyst/plans/logical/planning_native_relations.hpp"
#include "lemo/catalyst/connector/read/scan_builder.hpp"
#include "lemo/catalyst/connector/expressions/expression.hpp"
#include <typeinfo>
namespace lemo::catalyst::connector {
class RowLevelOperation : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const RowLevelOperation>;
    enum class Command { DELETE, UPDATE, MERGE };
    using References = std::vector<PlanningBorrow<const NamedReference>>;
    virtual std::string description() const { return typeid(*this).name(); }
    virtual Command command() const = 0;
    virtual PlanningBorrow<const ScanBuilder> new_scan_builder(const CaseInsensitiveStringMap &) const = 0;
    virtual WriteBuilder::Ptr new_write_builder(LogicalWriteInfo::Ptr) const = 0;
    // Called by V2Writes only when optimization removed the target scan.
    // The connector must still consume the query's output.
    virtual WriteBuilder::Ptr new_write_builder_without_target_scan(LogicalWriteInfo::Ptr info) const {
        return new_write_builder(info);
    }
    virtual References required_metadata_attributes() const { return {}; }
protected:
    explicit RowLevelOperation(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class SupportsDelta : public RowLevelOperation {
public:
    using Ptr = PlanningBorrow<const SupportsDelta>;
    virtual DeltaWriteBuilder::Ptr new_delta_write_builder(LogicalWriteInfo::Ptr) const = 0;
    WriteBuilder::Ptr new_write_builder(LogicalWriteInfo::Ptr info) const final {
        return new_delta_write_builder(info);
    }
    virtual References row_id() const = 0;
    virtual bool represent_update_as_delete_and_insert() const { return false; }
protected:
    explicit SupportsDelta(PlanningOwnerAccess &access) noexcept : RowLevelOperation(access) {}
};
class RowLevelOperationInfo : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const RowLevelOperationInfo>;
    virtual const CaseInsensitiveStringMap &options() const = 0;
    virtual RowLevelOperation::Command command() const = 0;
protected:
    explicit RowLevelOperationInfo(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
class RowLevelOperationInfoImpl final : public RowLevelOperationInfo {
    struct GCArgs {
        RowLevelOperation::Command command;
        QualifiedNative<CaseInsensitiveStringMap> options;
    };
    friend struct catalyst::NodeFactory<RowLevelOperationInfoImpl>;
    static GCArgs prepare(PlanningOwnerAccess &, RowLevelOperation::Command command, CaseInsensitiveStringMap options) {
        return {command, qualify_native(std::move(options))};
    }
public:
    RowLevelOperationInfoImpl(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : RowLevelOperationInfo(access), command_(args.command), options_(std::move(args.options)) {}
    const CaseInsensitiveStringMap &options() const override { return options_.get(); }
    RowLevelOperation::Command command() const override { return command_; }
private:
    RowLevelOperation::Command command_;
    QualifiedNative<CaseInsensitiveStringMap> options_;
};
class RowLevelOperationBuilder : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const RowLevelOperationBuilder>;
    virtual RowLevelOperation::Ptr build() const = 0;
protected:
    explicit RowLevelOperationBuilder(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
}
