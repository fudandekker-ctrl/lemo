// Spark 4.0.1, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/catalog/truncatable_table.hpp"
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
namespace lemo::catalyst {
class SupportsDeleteV2 : public TruncatableTable {
public:
    using Predicates = std::vector<connector::filter::Predicate::Ptr>;
    virtual bool can_delete_where(const Predicates &) const { return true; }
    virtual void delete_where(const Predicates &) const = 0;
    bool truncate_table() const override;
};
}
