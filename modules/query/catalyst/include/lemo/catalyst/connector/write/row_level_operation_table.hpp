// Spark 4.0.1 RowLevelOperationTable.scala; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/catalog/supports_row_level_operations.hpp"
#include "lemo/catalyst/catalog/supports_read.hpp"
#include "lemo/catalyst/catalog/supports_write.hpp"
namespace lemo::catalyst::connector {
class RowLevelOperationTable final : public Table, public SupportsRead, public SupportsWrite {
    struct GCArgs {
        std::tuple<cppgc::Member<const Table>, cppgc::Member<const RowLevelOperation>> fields;
    };
    friend struct catalyst::NodeFactory<RowLevelOperationTable>;
    static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const Table> table, RowLevelOperation::Ptr operation) {
        if (!table || !dynamic_cast<const SupportsRowLevelOperations *>(&*table) || !operation) {
            throw std::invalid_argument("RowLevelOperationTable requires its original row-level table and operation");
        }
        return {{access.member(table), access.member(operation)}};
    }
public:
    using Ptr = PlanningBorrow<const RowLevelOperationTable>;
    RowLevelOperationTable(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Table(access), fields_(std::move(args.fields)) {}
    PlanningBorrow<const Table> table() const { return CurrentAccess::get().local(fields_.get<0>()); }
    RowLevelOperation::Ptr operation() const { return CurrentAccess::get().local(fields_.get<1>()); }
    std::string name() const override { return table()->name(); }
    PlanSchema schema() const override { return table()->schema(); }
    std::vector<Column::Ptr> columns() const override { return table()->columns(); }
    std::set<TableCapability> capabilities() const override { return table()->capabilities(); }
    PlanningBorrow<const ScanBuilder> new_scan_builder(const CaseInsensitiveStringMap &options) const override {
        return operation()->new_scan_builder(options);
    }
    WriteBuilder::Ptr new_write_builder(LogicalWriteInfo::Ptr info) const override {
        return operation()->new_write_builder(info);
    }
    void Trace(cppgc::Visitor *visitor) const override {
        Table::Trace(visitor);
        fields_.Trace(visitor);
    }
private:
    PlanningFields<cppgc::Member<const Table>, cppgc::Member<const RowLevelOperation>> fields_;
};
}
