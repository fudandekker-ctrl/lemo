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
#include <optional>
#include <string>
#include <stdexcept>
#include <utility>
namespace cspark::catalyst {
class CurrentUserContext {
public:
    using Snapshot = std::optional<std::string>;
    static Snapshot capture() { return current_user_; }
    static std::string get_current_user() {
        if (!current_user_) throw std::logic_error("current user requires trusted PG session context");
        return *current_user_;
    }
    static std::string get_current_user_or_empty() { return current_user_.value_or(""); }
    class Scope {
    public:
        explicit Scope(Snapshot user) : previous_(std::move(current_user_)) { current_user_=std::move(user); }
        ~Scope() { current_user_=std::move(previous_); }
        Scope(const Scope &)=delete;
        Scope &operator=(const Scope &)=delete;
    private:
        Snapshot previous_;
    };
    template<class Function> static decltype(auto) with_current_user(Snapshot user, Function &&action) {
        Scope scope(std::move(user)); return std::forward<Function>(action)();
    }
private:
    inline static thread_local Snapshot current_user_;
};
} // namespace cspark::catalyst
