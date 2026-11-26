// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/connector/write/supports_truncate.hpp"
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
namespace lemo::catalyst::connector {
class SupportsOverwriteV2 : public SupportsTruncate {
public:
    using Predicates = std::vector<filter::Predicate::Ptr>;
    virtual bool can_overwrite(const Predicates &) const { return true; }
    virtual WriteBuilder::Ptr overwrite(const Predicates &) const = 0;
    WriteBuilder::Ptr truncate() const override;
};
}
