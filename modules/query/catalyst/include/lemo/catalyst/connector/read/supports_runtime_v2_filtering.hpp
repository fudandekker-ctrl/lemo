// Spark 4.0.1 SupportsRuntimeV2Filtering.java, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/connector/read/scan.hpp"
#include "lemo/catalyst/connector/expressions/filter/predicate.hpp"
namespace lemo::catalyst {
class SupportsRuntimeV2Filtering : public Scan {
public:
    using References = std::vector<PlanningBorrow<const connector::NamedReference>>;
    using Predicates = std::vector<connector::filter::Predicate::Ptr>;
    virtual References filter_attributes() const = 0;
    // ANDed predicates may prune existing input partitions. Providers which
    // report partitioning must retain its count/layout, replacing empty slots;
    // to_batch() is called again after filtering. No default no-op is supplied.
    virtual void filter(const Predicates &) const = 0;
    // Optional input to the independent pruning cost when a native scan has
    // exact rows but no logical size. Ordinary scan statistics stay separate.
    virtual std::optional<int64_t> runtime_filter_cost_row_count() const { return {}; }
    // Native scan providers can isolate the selection from physical plan copies.
    virtual PlanningBorrow<const SupportsRuntimeV2Filtering> copy_for_runtime_filtering() const { return {}; }
protected:
    explicit SupportsRuntimeV2Filtering(PlanningOwnerAccess &access) noexcept : Scan(access) {}
};
}
