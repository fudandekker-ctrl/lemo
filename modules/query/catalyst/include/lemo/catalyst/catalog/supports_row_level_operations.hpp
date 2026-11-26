// Spark 4.0.1 SupportsRowLevelOperations.java; fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include "lemo/catalyst/catalog/table.hpp"
#include "lemo/catalyst/connector/write/row_level_operation.hpp"
namespace lemo::catalyst {
class SupportsRowLevelOperations : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual connector::RowLevelOperationBuilder::Ptr new_row_level_operation_builder(
        connector::RowLevelOperationInfo::Ptr) const = 0;
};
}
