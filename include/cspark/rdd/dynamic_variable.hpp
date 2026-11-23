/*
 * Native thread support for Spark 4.0.1 and Scala 2.13.16 DynamicVariable.
 * Licensed under Apache License 2.0. https://www.apache.org/licenses/LICENSE-2.0
 * DynamicVariable adaptation copyright EPFL and Lightbend, Inc. dba Akka.
 * Runtime references are documented in the owning scheduler contract.
 */
#pragma once
#include "cspark/rdd/thread_context.hpp"
#include <exception>
#include <functional>
#include <optional>
#include <type_traits>
namespace cspark::util {
template<class T> class DynamicVariable {
    static_assert(std::is_copy_constructible_v<T>, "Use an owned reference for native object-valued bindings");
public:
    explicit DynamicVariable(T initial)
        : key_(std::make_shared<ThreadContext::Key>()), initial_(std::make_shared<const std::any>(std::move(initial))) {}
    DynamicVariable(const DynamicVariable &) = delete;
    DynamicVariable &operator=(const DynamicVariable &) = delete;
    T value() const { auto current=ThreadContext::get(key_,initial_);return std::any_cast<const T &>(*current); }
    void set_value(T value) { auto key=key_;ThreadContext::set(key,std::make_shared<const std::any>(std::move(value))); }
    template<class F> auto with_value(T new_value,F &&body) -> std::invoke_result_t<F> {
        using Result=std::invoke_result_t<F>;
        auto key=key_;
        auto old=ThreadContext::get(key,initial_);
        ThreadContext::set(key,std::make_shared<const std::any>(std::move(new_value)));
        std::exception_ptr error;
        if constexpr (std::is_void_v<Result>) {
            try { std::invoke(std::forward<F>(body)); } catch (...) { error=std::current_exception(); }
            ThreadContext::set(key,std::move(old));
            if (error) std::rethrow_exception(error);
        } else if constexpr (std::is_reference_v<Result>) {
            std::remove_reference_t<Result> *result=nullptr;
            try { auto &&returned=std::invoke(std::forward<F>(body));result=std::addressof(returned); } catch (...) { error=std::current_exception(); }
            ThreadContext::set(key,std::move(old));
            if (error) std::rethrow_exception(error);
            return static_cast<Result>(*result);
        } else {
            std::optional<Result> result;
            try { result.emplace(std::invoke(std::forward<F>(body))); } catch (...) { error=std::current_exception(); }
            ThreadContext::set(key,std::move(old));
            if (error) std::rethrow_exception(error);
            return std::move(*result);
        }
    }
private:
    const std::shared_ptr<ThreadContext::Key> key_;
    const ThreadContext::Value initial_;
};
}
