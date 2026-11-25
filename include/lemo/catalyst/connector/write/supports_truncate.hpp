// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/connector/write/write_builder.hpp"
namespace lemo::catalyst::connector {
// Interface capability on an actual WriteBuilder, avoiding a second managed base.
class SupportsTruncate : public cppgc::GarbageCollectedMixin {
public:
    void Trace(cppgc::Visitor *) const override {}
    virtual WriteBuilder::Ptr truncate() const = 0;
};
}
