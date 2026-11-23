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
