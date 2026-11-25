// Spark 4.0.1 SupportsRuntimeV2Filtering.java, fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e; Apache-2.0.
#pragma once
#include "lemo/catalyst/connector/read/scan.hpp"
#include "lemo/catalyst/connector/expressions/expression.hpp"
namespace lemo::catalyst::connector::filter {
// Typed public connector predicate role. Concrete providers supply their
// descriptors; this is not a Catalyst evaluator or a runtime row filter.
class Predicate : public connector::Expression {
public:
    using Ptr = PlanningBorrow<const Predicate>;
    virtual const std::string &name() const = 0;
protected:
    explicit Predicate(PlanningOwnerAccess &access) noexcept : connector::Expression(access) {}
};
}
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
protected:
    explicit SupportsRuntimeV2Filtering(PlanningOwnerAccess &access) noexcept : Scan(access) {}
};
}
