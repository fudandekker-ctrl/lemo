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
#include "cspark/catalyst/catalog/variable_manager.hpp"
#include <functional>
namespace cspark::catalyst {
// Catalyst's singleton context, not the sql/core script execution implementation.
// LexicalThreadLocal's private set + Handle.runWith are expressed with C++ RAII.
class SqlScriptingLocalVariableManager {
public:
    class Handle final {
    public:
        template<class F> decltype(auto) run_with(F &&body) const {
            struct Restore {
                std::shared_ptr<VariableManager> previous;
                ~Restore() { current_ = std::move(previous); }
            } restore{current_};
            current_ = value_;
            return std::invoke(std::forward<F>(body));
        }
    private:
        friend class SqlScriptingLocalVariableManager;
        explicit Handle(std::shared_ptr<VariableManager> value) : value_(std::move(value)) {}
        const std::shared_ptr<VariableManager> value_;
    };
    static Handle create(std::shared_ptr<VariableManager> manager) { return Handle(std::move(manager)); }
    static std::shared_ptr<VariableManager> get() { return current_; }
private:
    inline static thread_local std::shared_ptr<VariableManager> current_;
};
} // namespace cspark::catalyst
