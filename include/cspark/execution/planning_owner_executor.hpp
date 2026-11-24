#pragma once
#include <functional>
#include <future>
#include <memory>
#include <string>
#include <type_traits>
#include <utility>

namespace cspark::execution {
// A native host may attach owner-thread resources without introducing those
// dependencies into the executor. stop must tolerate a partially failed start.
// Once the worker starts, start/stop/destruction all run on that worker.
class OwnerLifecycle {
public:
    virtual ~OwnerLifecycle() noexcept = default;
    virtual void start() = 0;
    virtual void stop() noexcept = 0;
};
// This is a closed boundary for reviewed value snapshots/native artifacts.
// Copyability alone does not establish that a value contains no planning graph.
template<class T> struct PlanningOwnerResultTraits : std::bool_constant<
    std::is_void_v<T> || std::is_arithmetic_v<T> || std::is_enum_v<T> ||
    std::is_same_v<T, std::string>> {};

// Dedicated planning access owner, not a Task scheduler or a GC root registry.
// Callers must not hold locks needed by owner work, or wait on owner-dependent
// futures from an invocation. Captured planning references must stay on owner.
class PlanningOwnerExecutor final {
    struct State;
public:
    PlanningOwnerExecutor();
    explicit PlanningOwnerExecutor(std::unique_ptr<OwnerLifecycle>);
    ~PlanningOwnerExecutor();
    PlanningOwnerExecutor(const PlanningOwnerExecutor &) = delete;
    PlanningOwnerExecutor &operator=(const PlanningOwnerExecutor &) = delete;
    PlanningOwnerExecutor(PlanningOwnerExecutor &&) = delete;
    PlanningOwnerExecutor &operator=(PlanningOwnerExecutor &&) = delete;

    template<class F, class R = std::invoke_result_t<F>>
    R invoke(F &&action) {
        static_assert(!std::is_reference_v<R> && !std::is_pointer_v<R> &&
            PlanningOwnerResultTraits<R>::value,
            "planning owner results require a reviewed value/artifact type");
        // Retain native state independently of the facade: action may release
        // its final facade reference while running on the owner.
        const auto state = state_;
        // packaged_task publishes completion after its callable returns, but
        // does not promise to destroy that callable at completion. Move the
        // actual request into an owner-local lifetime so neither the caller's
        // task reference nor its future can retain request captures afterward.
        auto request = std::make_unique<std::decay_t<F>>(std::forward<F>(action));
        auto task = std::make_shared<std::packaged_task<R()>>(
            [request = std::move(request)]() mutable -> R {
                auto owned_request = std::move(request);
                return std::invoke(*owned_request);
            });
        auto result = task->get_future();
        dispatch(state, [task] { (*task)(); });
        return result.get();
    }
    bool is_owner_thread() const;
    void assert_owner_thread() const;
    // Reject new external work and drain admitted invocations, including their
    // inline owner reentry. External callers join; owner callers request closure
    // without waiting on themselves. This does not capture/install ThreadContext.
    void close();
private:
    static void dispatch(const std::shared_ptr<State> &, std::function<void()>);
    static void run(const std::shared_ptr<State> &, std::unique_ptr<OwnerLifecycle>);
    const std::shared_ptr<State> state_;
};
} // namespace cspark::execution
