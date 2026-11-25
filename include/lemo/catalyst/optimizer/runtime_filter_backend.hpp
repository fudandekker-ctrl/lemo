// DuckDB boundary for Spark 4.0.1 InjectRuntimeFilter/BloomFilterAggregate.
// Fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e. Apache 2.0.
#pragma once
#include "lemo/catalyst/expressions/aggregate/interfaces.hpp"
#include <optional>
#include <cstdint>
namespace lemo::catalyst {
struct RuntimeBloomFilterSizing {
    int64_t expected_num_items, max_num_items, num_bits, max_num_bits;
};
// Bound expression construction only. The native owner must qualify one
// compatible hash/aggregate/lookup family (including NULL/empty semantics).
// No evaluator, live aggregate state, serializer or connection enters this API.
class RuntimeFilterBackend : public execution::PlanningHeapObject {
public:
    using Ptr = PlanningBorrow<const RuntimeFilterBackend>;
    virtual bool can_bind_pair(Expression::Ptr application_key, Expression::Ptr creation_key) const = 0;
    // Source XxHash64's unary default seed is 42 on both sides. A provider must
    // bind the same equality/hash domain, never guess a function by its name.
    virtual Expression::Ptr bind_hash64(Expression::Ptr key) const = 0;
    virtual PlanningBorrow<const AggregateFunction> bind_bloom_aggregate(Expression::Ptr hashed_key,
        std::optional<int64_t> positive_row_count, const RuntimeBloomFilterSizing &) const = 0;
    virtual Expression::Ptr bind_might_contain(Expression::Ptr uncorrelated_scalar_subquery,
        Expression::Ptr hashed_key) const = 0;
    // Source pattern: BloomFilterMightContain(_, XxHash64(Seq(key), seed)).
    // Only a genuinely bound pair may expose its pre-hash key for deduplication.
    virtual std::optional<Expression::Ptr> application_key(Expression::Ptr predicate) const = 0;
protected:
    explicit RuntimeFilterBackend(PlanningOwnerAccess &access) noexcept : PlanningHeapObject(access) {}
};
} // namespace lemo::catalyst
