// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
// SupportsWrite.java, following the existing SupportsRead traced mixin boundary.
#pragma once
#include "lemo/catalyst/connector/write/write_builder.hpp"
#include "lemo/catalyst/connector/write/logical_write_info.hpp"
namespace lemo::catalyst {
class SupportsWrite : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual connector::WriteBuilder::Ptr new_write_builder(connector::LogicalWriteInfo::Ptr) const = 0;
};
} // namespace lemo::catalyst
