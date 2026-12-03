// Spark 4.0.1 Aggregate companion metadata predicates; fixed
// 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache-2.0.
#pragma once
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"

namespace lemo::catalyst {
// Synchronously borrowed, qualified backend facts. No adapter or engine state
// is retained by an LP. This does not define UnsafeRow, a native aggregate
// state, binary codec, hash table, evaluator or physical strategy selector.
class AggregateSupportAdapter {
public:
    virtual ~AggregateSupportAdapter() = default;
    virtual bool is_mutable_buffer_type(const AnnotatedType &) const = 0;
    virtual bool is_binary_stable(const AnnotatedType &) const = 0;
    virtual bool is_typed_imperative(PlanningBorrow<const AggregateFunction>) const = 0;
};
} // namespace lemo::catalyst
