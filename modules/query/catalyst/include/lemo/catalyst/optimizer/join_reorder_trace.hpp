#pragma once
#include <cstdint>
#include <optional>

namespace lemo::catalyst {
// Synchronous owner-thread diagnostics. A region may stop at its first unknown
// input. Never fetch additional statistics just to complete the trace.
struct JoinReorderTrace {
    uint64_t input_relations = 0, checked_row_counts = 0, known_row_counts = 0;
    uint64_t join_keys = 0, join_keys_with_stats = 0;
    bool key_counts_available = false;
    const char *outcome = "failed";
    std::optional<uint64_t> search_ns;
    std::optional<bool> join_order_changed;

    using Observer = void (*)(const JoinReorderTrace &) noexcept;
    class Scope final {
    public:
        explicit Scope(Observer observer) noexcept : previous_(current_) { current_ = observer; }
        ~Scope() { current_ = previous_; }
        Scope(const Scope &) = delete;
        Scope &operator=(const Scope &) = delete;
    private:
        Observer previous_;
    };
    static Observer observer() noexcept { return current_; }
private:
    inline static thread_local Observer current_ = nullptr;
};
} // namespace lemo::catalyst
