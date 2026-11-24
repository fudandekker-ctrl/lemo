/*
 * Licensed to the Apache Software Foundation (ASF) under one or more
 * contributor license agreements.  See the NOTICE file distributed with
 * this work for additional information regarding copyright ownership.
 * The ASF licenses this file to You under the Apache License, Version 2.0
 * (the "License"); you may not use this file except in compliance with
 * the License.  You may obtain a copy of the License at
 *
 *    http://www.apache.org/licenses/LICENSE-2.0
 *
 * Unless required by applicable law or agreed to in writing, software
 * distributed under the License is distributed on an "AS IS" BASIS,
 * WITHOUT WARRANTIES OR CONDITIONS OF ANY KIND, either express or implied.
 * See the License for the specific language governing permissions and
 * limitations under the License.
 */
// C++ adaptation of Apache Spark 4.0.1, commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#pragma once
#include <exception>
#include <functional>
#include <mutex>
#include <new>
#include <optional>
#include <stdexcept>
#include <type_traits>
#include <utility>
#include <variant>
#include "cspark/catalyst/trees/planning_callable.hpp"

namespace cspark::catalyst {
// Spark core/util/LazyTry.scala. Unlike an ordinary lazy value, application
// failures complete initialization and are rethrown on every subsequent get.
// bad_alloc is the C++ allocation-failure counterpart of a fatal VM failure:
// it escapes initialization, leaving the value eligible for another attempt.
// C++17 exception_ptr preserves the original exception, not JVM caller traces.
template<class T>
class LazyTry final {
    static_assert(std::is_void_v<T> || (std::is_object_v<T> && !std::is_const_v<T>),
                  "LazyTry requires a non-const object type or void");
    using Stored = std::conditional_t<std::is_void_v<T>, std::monostate, T>;
    static_assert(LegacyDeferredValueAllowed<Stored>::value,
                  "planning graph values require PlanningLazyTry");
public:
    explicit LazyTry(std::function<T()> initialize) : initialize_(std::move(initialize)) {
        if (!initialize_) throw std::invalid_argument("LazyTry requires an initializer");
    }
    LazyTry(const LazyTry &) = delete;
    LazyTry &operator=(const LazyTry &) = delete;
    LazyTry(LazyTry &&) = delete;
    LazyTry &operator=(LazyTry &&) = delete;

    // The stored object is owned by this wrapper. Return a stable reference,
    // including for move-only handles; void initializers only signal completion.
    decltype(auto) get() const {
        std::call_once(once_, [this] {
            try {
                if constexpr (std::is_void_v<T>) {
                    initialize_();
                    value_.emplace();
                } else {
                    value_.emplace(initialize_());
                }
            } catch (const std::bad_alloc &) {
                throw;
            } catch (...) {
                failure_ = std::current_exception();
            }
        });
        if (failure_) std::rethrow_exception(failure_);
        if constexpr (!std::is_void_v<T>) return static_cast<const Stored &>(*value_);
    }
private:
    const std::function<T()> initialize_;
    mutable std::once_flag once_;
    mutable std::optional<Stored> value_;
    mutable std::exception_ptr failure_;
};
} // namespace cspark::catalyst


// Planning-domain deferred values are a separate lifetime contract from the
// native LazyTry above. A facade is a frame-local Borrow; its actual initializer,
// successful value and shared failure record are managed fields.
#include "cspark/catalyst/analysis/planning_failure.hpp"

namespace cspark::catalyst {
namespace planning_lazy_detail {
template<class T> struct Result {
    using Stored = typename FieldCodec<T>::Stored;
    static Stored initialize(PlanningOwnerAccess &access, const PlanningClosure<T()> &initializer) {
        return FieldCodec<T>::store(access, initializer());
    }
    static T read(PlanningOwnerAccess &access, const Stored &stored) {
        return FieldRead<Stored>::read(access, stored);
    }
};
template<> struct Result<void> {
    using Stored = bool;
    static Stored initialize(PlanningOwnerAccess &, const PlanningClosure<void()> &initializer) {
        initializer();
        return true;
    }
    static void read(PlanningOwnerAccess &, const Stored &) {}
};
}
template<class T> class PlanningLazyTry {
    using Result = planning_lazy_detail::Result<T>;
    using StoredValue = typename Result::Stored;
    using Initializer = PlanningClosure<T()>;
    using StoredInitializer = typename FieldCodec<Initializer>::Stored;
public:
    class State final : public execution::PlanningHeapObject {
        using Fields = PlanningFields<StoredInitializer, std::optional<StoredValue>,
            cppgc::Member<const PlanningFailure>, bool>;
    public:
        State(PlanningOwnerAccess &access, StoredInitializer &&initializer) noexcept
            : PlanningHeapObject(access), fields_(std::tuple<StoredInitializer,
                std::optional<StoredValue>, cppgc::Member<const PlanningFailure>, bool>(
                    std::move(initializer), std::optional<StoredValue>{}, cppgc::Member<const PlanningFailure>{}, false)) {}
        T get(PlanningOwnerAccess &access) {
            if (!fields_.template get<3>()) {
                try {
                    const auto initialize = FieldRead<StoredInitializer>::read(access, fields_.template get<0>());
                    auto value = Result::initialize(access, initialize);
                    fields_.template get<1>().emplace(std::move(value));
                    fields_.template get<3>() = true;
                } catch (...) {
                    // capture_current rethrows fatal/cancel/unqualified errors.
                    // Such an initialization remains eligible for another try.
                    const auto failure = PlanningFailure::capture_current(access);
                    fields_.template get<2>() = access.member(failure);
                    fields_.template get<3>() = true;
                }
            }
            if (fields_.template get<2>())
                PlanningFailure::rethrow(access, access.local(fields_.template get<2>()));
            return Result::read(access, *fields_.template get<1>());
        }
        void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
    private:
        Fields fields_;
    };
    explicit PlanningLazyTry(PlanningBorrow<State> state) : state_(std::move(state)) {}
    static PlanningLazyTry make(PlanningOwnerAccess &access, const Initializer &initializer) {
        if (!initializer) throw std::invalid_argument("PlanningLazyTry requires an initializer");
        auto stored = FieldCodec<Initializer>::store(access, initializer);
        return PlanningLazyTry(access.template make_local<State>(std::move(stored)));
    }
    template<class Captures, class F> static PlanningLazyTry make(
            PlanningOwnerAccess &access, const Captures &captures, F function) {
        return make(access, Initializer::make(access, captures, function));
    }
    T get() const {
        auto access = execution::CurrentAccess::get();
        return state_->get(access);
    }
    PlanningBorrow<State> state() const { return state_; }
private:
    PlanningBorrow<State> state_;
};
template<class T> struct LegacyDeferredValueAllowed<PlanningLazyTry<T>> : std::false_type {};
template<class T> struct PlanningLazyTryField {
    cppgc::Member<typename PlanningLazyTry<T>::State> state;
};
template<class T> struct PlanningFieldTraits<PlanningLazyTryField<T>> {
    static constexpr bool allowed = true;
    static void trace(cppgc::Visitor *visitor, const PlanningLazyTryField<T> &field) { visitor->Trace(field.state); }
    static void pin_into(PlanningOwnerAccess &access, const PlanningLazyTryField<T> &field) { (void)access.local(field.state); }
};
template<class T> struct FieldCodec<PlanningLazyTry<T>> {
    using Stored = PlanningLazyTryField<T>;
    static Stored store(PlanningOwnerAccess &access, const PlanningLazyTry<T> &value) {
        return {access.member(value.state())};
    }
};
template<class T> struct FieldRead<PlanningLazyTryField<T>> {
    using Local = PlanningLazyTry<T>;
    static Local read(PlanningOwnerAccess &access, const PlanningLazyTryField<T> &field) {
        return Local(access.local(field.state));
    }
};
} // namespace cspark::catalyst
