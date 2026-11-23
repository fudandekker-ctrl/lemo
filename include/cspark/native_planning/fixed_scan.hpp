#pragma once
#include "cspark/native_planning/catalyst_query.hpp"
#include "cspark/plan/source_partitions.hpp"

namespace cspark {
// Immutable fixed input facts, without SourceId, ValueId, Task port, readers or
// a distributed physical plan. The catalog owns the authoritative definition;
// ranges are derived once from its already fixed footer facts.
class NativeFixedInput final {
public:
    const std::string &table_name() const { return table_name_; }
    const TableDefinition &definition() const { return fixed_->at(table_name_); }
    const std::vector<physical::SourceRange> &ranges() const { return ranges_; }
private:
    friend void validate_native_fixed_scan(const catalyst::Scan &, const BoundRelation &);
    friend NativeQueryTable::ReadBuilder make_native_fixed_read_builder(
        TableCatalog, physical::SourceDomainSplitProvider);
    NativeFixedInput(std::shared_ptr<const TableCatalog>, std::string);
    const std::shared_ptr<const TableCatalog> fixed_;
    const std::string table_name_;
    const std::vector<physical::SourceRange> ranges_;
};
// The following lowerer consumes this exact domain owner and original slice
// value; it must not rediscover files, resolve latest or invent another codec.
class NativeFixedInputPartition final : public catalyst::InputPartition {
public:
    const std::shared_ptr<const NativeFixedInput> &input() const { return input_; }
    const physical::PhysicalSourcePartition &partition() const { return partition_; }
private:
    friend class NativeFixedBatch;
    NativeFixedInputPartition(std::shared_ptr<const NativeFixedInput>, physical::PhysicalSourcePartition);
    const std::shared_ptr<const NativeFixedInput> input_;
    const physical::PhysicalSourcePartition partition_;
};
// Validate exact native Scan ownership against its authoritative fixed catalog.
// Metadata-only: no to_batch, split policy, source refresh or reader invocation.
void validate_native_fixed_scan(const catalyst::Scan &, const BoundRelation &);
// Take ownership of a query's pinned catalog. This is an ordinary fixed batch
// read adapter, not a resolver/read pin or a query planner. Every callback call
// creates a fresh builder; its Scan/Batch/partitions retain all required facts.
// Policy invocation and complete coverage validation occur only when the
// execution owner consumes Batch input partitions. Failed policy attempts do
// not publish partitions; BatchScanExec owns successful lazy-value caching.
NativeQueryTable::ReadBuilder make_native_fixed_read_builder(TableCatalog fixed,
    physical::SourceDomainSplitProvider split = physical::fixed_source_domain_partitions);
} // namespace cspark
