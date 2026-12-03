#pragma once
#include "lemo/master/output_tracker.hpp"
#include <cstdint>
#include <memory>

namespace lemo {
struct RegisteredExchange {
    uint32_t id = 0, stage = 0, port = 0;
    ExchangeKind kind = ExchangeKind::Hash;
    uint32_t buckets = 1;
    std::set<uint32_t> producers;
};
// Query-scoped layout/lifecycle control, not a second output-selection ledger.
// Registration follows the effective plan; AQE adopts only changed unstarted
// producers before dispatch, retaining existing producer registration objects.
// All physical locations remain in OutputTracker.
class ShuffleManager {
public:
    enum class State { Active, Retiring, Released };
    explicit ShuffleManager(const ExecutionPlan &plan);
    explicit ShuffleManager(std::shared_ptr<const ExecutionPlanSnapshot> plan);
    ShuffleManager(const ShuffleManager &) = delete;
    ShuffleManager &operator=(const ShuffleManager &) = delete;
    ShuffleManager(ShuffleManager &&) noexcept = default;
    ShuffleManager &operator=(ShuffleManager &&) noexcept = default;
    class PlanAdoption {
    public:
        PlanAdoption(PlanAdoption &&) noexcept = default;
    private:
        friend class ShuffleManager;
        PlanAdoption(std::shared_ptr<const uint8_t> owner, uint64_t revision)
            : owner_(std::move(owner)), revision_(revision) {}
        std::shared_ptr<const uint8_t> owner_;
        uint64_t revision_;
        std::set<uint32_t> removed_;
        std::map<uint32_t, RegisteredExchange> exchanges_;
        std::map<std::pair<uint32_t,uint32_t>,uint32_t> ports_;
    };
    // Caller certifies the plan and its never-started suffix. Preparation only
    // checks layout changes and allocates new registrations; it changes no facts.
    PlanAdoption prepare_adoption(const ExecutionPlan &, const std::vector<uint32_t> &revised,
        const std::vector<uint32_t> &retired = {}) const;
    // Same serialized control turn. Unchanged producer registrations retain
    // their objects; output selections/materializations are never copied here.
    void adopt_plan(PlanAdoption adoption);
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
    std::shared_ptr<const uint8_t> identity_ = std::make_shared<const uint8_t>(0);
    uint64_t revision_ = 0;
};
class ShuffleBlockResolver {
public:
    ShuffleBlockResolver(const ShuffleManager &manager, const OutputTracker &outputs)
        : manager_(manager), outputs_(outputs) {}
    // Also accepts narrow/result blocks without an explicit Exchange.
    // Requires a complete Stage; table handoffs remain forbidden.
    std::optional<TrackedOutputBlock> block(const ProducerPartition &ref) const;
private:
    const ShuffleManager &manager_;
    const OutputTracker &outputs_;
};
} // namespace lemo
