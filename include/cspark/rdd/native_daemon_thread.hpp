/*
 * Native thread support for Spark 4.0.1 and Scala 2.13.16 DynamicVariable.
 * Licensed under Apache License 2.0. https://www.apache.org/licenses/LICENSE-2.0
 * DynamicVariable adaptation copyright EPFL and Lightbend, Inc. dba Akka.
 * Runtime references are documented in the owning scheduler contract.
 */
#pragma once
#include "cspark/rdd/thread_context.hpp"
#include <cstdint>
#include <exception>
#include <functional>
#include <string>
namespace cspark::util {
// The daemon-thread subset required by AsyncEventQueue and stopInNewThread.
// Inheritance is captured at construction, never at delayed start().
class NativeDaemonThread {
    struct State;
public:
    NativeDaemonThread(std::string name,std::function<void()> body);
    ~NativeDaemonThread() = default;
    NativeDaemonThread(const NativeDaemonThread &) = delete;
    NativeDaemonThread &operator=(const NativeDaemonThread &) = delete;
    void start(std::shared_ptr<void> keep_alive = {});
    bool join(int64_t timeout_ms = 0);
    bool is_current() const;
    bool is_alive() const;
    std::exception_ptr uncaught_error() const;
    std::string name() const;
private:
    static void run(std::shared_ptr<State>,std::shared_ptr<void>) noexcept;
    const std::shared_ptr<State> state_;
};
}
