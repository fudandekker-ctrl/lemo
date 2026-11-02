#pragma once
#include "cspark/master/output_tracker.hpp"

namespace cspark {
struct RegisteredExchange {
    uint32_t id = 0, stage = 0, port = 0;
    ExchangeKind kind = ExchangeKind::Hash;
    uint32_t buckets = 1;
    std::set<uint32_t> producers;
};
// Query-scoped layout/lifecycle control, not a second output-selection ledger.
// Registration follows the effective plan; AQE replaces it before dispatch.
// All physical locations remain in OutputTracker.
class ShuffleManager {
public:
    enum class State { Active, Retiring, Released };
    explicit ShuffleManager(const ExecutionPlan &plan);
    explicit ShuffleManager(std::shared_ptr<const ExecutionPlanSnapshot> plan);
    const RegisteredExchange &exchange(uint32_t id) const;
    const RegisteredExchange *layout(uint32_t stage, uint32_t port) const;
    void require_active() const;
    void retire();
    // Caller has retired query consumers and stopped/joined file serving.
    // Physical Worker cleanup remains subject to confirmed close_query.
    void release();
    State state() const { return state_; }
private:
    void register_layouts(const ExecutionPlan &plan);
    std::map<uint32_t, RegisteredExchange> exchanges_;
    std::map<std::pair<uint32_t,uint32_t>,uint32_t> ports_;
    State state_ = State::Active;
};
class ShuffleBlockResolver {
public:
    ShuffleBlockResolver(const ShuffleManager &manager, const OutputTracker &outputs)
        : manager_(manager), outputs_(outputs) {}
    // Also accepts narrow/result blocks without an explicit Exchange.
    // Requires a complete Stage; table handoffs remain forbidden.
    std::optional<TrackedOutputBlock> block(const ProducerPartition &ref) const;
    // Whole Parquet blocks only. No arbitrary byte slicing or new partitioning.
    std::vector<TrackedOutputBlock> range(uint32_t exchange,
        const std::vector<uint32_t> &producers, const std::vector<uint32_t> &buckets) const;
private:
    const ShuffleManager &manager_;
    const OutputTracker &outputs_;
};
} // namespace cspark
