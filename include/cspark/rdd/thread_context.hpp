/*
 * Native thread support for Spark 4.0.1 and Scala 2.13.16 DynamicVariable.
 * Licensed under Apache License 2.0. https://www.apache.org/licenses/LICENSE-2.0
 * DynamicVariable adaptation copyright EPFL and Lightbend, Inc. dba Akka.
 * Runtime references are documented in the owning scheduler contract.
 */
#pragma once
#include <any>
#include <memory>
namespace cspark::util {
template<class T> class DynamicVariable;
class ThreadContext {
    struct State;
    struct Key {};
    using Value = std::shared_ptr<const std::any>;
    template<class T> friend class DynamicVariable;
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
    // Root bootstrap is explicit. A foreign std::thread must not silently read false.
    static Binding bind_root();
    static Binding bind(const Snapshot &snapshot);
    static Snapshot capture();
    static bool is_bound() noexcept;
private:
    static Value get(const std::shared_ptr<Key> &, const Value &initial);
    static void set(const std::shared_ptr<Key> &, Value);
    static std::shared_ptr<State> &current();
};
}
