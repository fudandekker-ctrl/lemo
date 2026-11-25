/*
 * Native thread support for Spark 4.0.1 and Scala 2.13.16 DynamicVariable.
 * Licensed under Apache License 2.0. https://www.apache.org/licenses/LICENSE-2.0
 * DynamicVariable adaptation copyright EPFL and Lightbend, Inc. dba Akka.
 * Runtime references are documented in the owning scheduler contract.
 */
#pragma once
#include <thread>
#include <any>
#include <functional>
#include <memory>
namespace cspark::util {
template<class T> class DynamicVariable;
class InheritableLocalProperties;
class ThreadContext {
    struct State;
    using Value = std::shared_ptr<const std::any>;
    struct Key {
        // Ordinary DynamicVariable values retain object identity on inheritance.
        // Only an explicitly installed typed property binding supplies a clone.
        std::function<Value(const Value &)> child_clone;
    };
    template<class T> friend class DynamicVariable;
    friend class InheritableLocalProperties;
public:
    class Snapshot {
    public:
        Snapshot(const Snapshot &) = default;
        Snapshot(Snapshot &&) = default;
    private:
        friend class ThreadContext;
        explicit Snapshot(std::shared_ptr<const State> state) : state_(std::move(state)) {}
        const std::shared_ptr<const State> state_;
    };
    class Binding {
    public:
        ~Binding();
        Binding(const Binding &) = delete;
        Binding &operator=(const Binding &) = delete;
    private:
        friend class ThreadContext;
        explicit Binding(std::shared_ptr<State> state);
    };
    // Explicit captured-request scope for an existing executor thread. Unlike
    // bind(), it restores the exact prior binding, including an unbound caller.
    class CapturedBinding {
    public:
        ~CapturedBinding() noexcept;
        CapturedBinding(const CapturedBinding &) = delete;
        CapturedBinding &operator=(const CapturedBinding &) = delete;
        CapturedBinding(CapturedBinding &&) = delete;
        CapturedBinding &operator=(CapturedBinding &&) = delete;
    private:
        friend class ThreadContext;
        explicit CapturedBinding(std::shared_ptr<State>);
        std::shared_ptr<State> previous_, installed_;
        const std::thread::id thread_ = std::this_thread::get_id();
    };
    static CapturedBinding bind_captured(const Snapshot &snapshot);
    // Root bootstrap is explicit. A foreign std::thread must not silently read false.
    static Binding bind_root();
    static Binding bind(const Snapshot &snapshot);
    static Snapshot capture();
    static bool is_bound() noexcept;
private:
    static Value get(const std::shared_ptr<Key> &, const Value &initial);
    static Value get_or_initialize(const std::shared_ptr<Key> &, const std::function<Value()> &);
    static std::shared_ptr<State> inherit(const State &);
    static void set(const std::shared_ptr<Key> &, Value);
    static std::shared_ptr<State> &current();
};
}
