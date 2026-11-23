#pragma once
#include "cspark/native_planning/catalyst_aggregate.hpp"
namespace cspark {
// Owner-issued native state identity, not a distributed-phase capability.
// No Connection, kernel callback or live aggregate state is retained.
class NativeAggregateStateBinding final {
public:
    NativeAggregateStateBinding(const NativeAggregateStateBinding &) = delete;
    NativeAggregateStateBinding &operator=(const NativeAggregateStateBinding &) = delete;
    bool equals(const NativeAggregateStateBinding &) const;
    void revalidate(duckdb::Connection &, const catalyst::NativeAggregateFunction &) const;
    const duckdb::LogicalType &state_type() const;
    const duckdb::LogicalType &carrier_type() const;
    const std::vector<duckdb::LogicalType> &arguments() const;
    const std::string &engine_version() const;
    const std::string &function_identity() const;
    const std::string &codec_identity() const;
private:
    struct Impl;
    explicit NativeAggregateStateBinding(std::shared_ptr<const Impl>);
    const std::shared_ptr<const Impl> impl_;
    friend std::shared_ptr<const NativeAggregateStateBinding> qualify_native_aggregate_state(
        duckdb::Connection &, const catalyst::NativeAggregateFunction &);
};
std::shared_ptr<const NativeAggregateStateBinding> qualify_native_aggregate_state(
    duckdb::Connection &, const catalyst::NativeAggregateFunction &);
} // namespace cspark
