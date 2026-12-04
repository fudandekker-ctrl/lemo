#pragma once
#include "lemo/catalyst/analysis/planning_failure.hpp"
#include "lemo/catalyst/trees/planning_fields.hpp"
#include "lemo/common/cancelled.hpp"
#include <any>
#include <memory>
#include <new>
#include <optional>
#include <string>

namespace lemo::broadcast { template<class T> class Broadcast; }
namespace lemo::execution {
// A native result, not a container for arbitrary erased planning objects.
// Concrete providers must qualify their exact native value before erasure.
class NativeBroadcastPayload final {
public:
    template<class T> static NativeBroadcastPayload make(catalyst::QualifiedNative<T> value) {
        return NativeBroadcastPayload(std::any(value.get()));
    }
    static NativeBroadcastPayload from_any(std::any value) {
        if (value.type() == typeid(NativeBroadcastPayload))
            return std::any_cast<NativeBroadcastPayload>(std::move(value));
        // Retain the preexisting fixture domains. Production native providers
        // must supply the explicitly qualified wrapper above.
        if (value.type() == typeid(std::string)) return NativeBroadcastPayload(std::move(value));
        using EmptyBroadcast = std::shared_ptr<broadcast::Broadcast<int>>;
        if (value.type() == typeid(EmptyBroadcast) && !std::any_cast<const EmptyBroadcast &>(value))
            return NativeBroadcastPayload(std::move(value));
        throw std::invalid_argument("Broadcast provider requires explicit native payload qualification");
    }
    std::any value() const { return value_; }
private:
    explicit NativeBroadcastPayload(std::any value) noexcept : value_(std::move(value)) {}
    std::any value_;
};
} // namespace lemo::execution

namespace lemo::catalyst {
template<> struct NativeQualification<execution::NativeBroadcastPayload> {
    // All constructors are closed above: an arbitrary std::any cannot enter.
    static execution::NativeBroadcastPayload prepare(execution::NativeBroadcastPayload value) { return value; }
    static void validate(const execution::NativeBroadcastPayload &) {}
};
} // namespace lemo::catalyst

namespace lemo::execution {
// Owner initializer state. The user function is stack-only. Failure is a real
// planning edge; native runtime errors remain their original qualified leaf in
// that record, rather than becoming Task/QueryStage execution status.
class PlanningBroadcastStage final {
    using Stored = std::tuple<std::optional<catalyst::QualifiedNative<NativeBroadcastPayload>>,
        cppgc::Member<const catalyst::PlanningFailure>, bool>;
public:
    PlanningBroadcastStage() noexcept : fields_(Stored{std::nullopt, nullptr, false}) {}
    template<class F> NativeBroadcastPayload get_qualified(F &&initialize) const {
        auto access = CurrentAccess::get();
        if (!fields_.get<2>()) {
            try {
                auto value = NativeBroadcastPayload::from_any(std::forward<F>(initialize)());
                fields_.get<0>().emplace(catalyst::qualify_native(std::move(value)));
                fields_.get<2>() = true;
            } catch (const std::bad_alloc &) { throw; }
            catch (const lemo::Cancelled &) { throw; }
            catch (...) {
                fields_.get<1>() = access.member(catalyst::PlanningFailure::capture_current(access));
                fields_.get<2>() = true;
            }
        }
        if (fields_.get<1>()) catalyst::PlanningFailure::rethrow(access, access.local(fields_.get<1>()));
        return fields_.get<0>()->get();
    }
    template<class F> std::any get(F &&initialize) const {
        return get_qualified(std::forward<F>(initialize)).value();
    }
    void Trace(cppgc::Visitor *visitor) const { fields_.Trace(visitor); }
private:
    mutable catalyst::PlanningFields<std::optional<catalyst::QualifiedNative<NativeBroadcastPayload>>,
        cppgc::Member<const catalyst::PlanningFailure>, bool> fields_;
};
} // namespace lemo::execution
