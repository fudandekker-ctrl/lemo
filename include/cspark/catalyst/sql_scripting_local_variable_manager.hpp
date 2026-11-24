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
    class State final : public execution::PlanningHeapObject {
        using GCArgs = std::tuple<cppgc::Member<const VariableManager>>;
        friend struct NodeFactory<State>;
        static GCArgs prepare(PlanningOwnerAccess &) { return {cppgc::Member<const VariableManager>{}}; }
    public:
        State(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
        PlanningBorrow<const VariableManager> current() const {
            auto access = CurrentAccess::get(); return access.local(fields_.get<0>());
        }
        void install(PlanningBorrow<const VariableManager> value) const {
            auto access = CurrentAccess::get(); fields_.get<0>() = access.member(value);
        }
        void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
    private:
        mutable PlanningFields<cppgc::Member<const VariableManager>> fields_;
    };
    static PlanningBorrow<const State> state() {
        auto access = CurrentAccess::get();
        return access.host_service<State>("catalyst.sql_scripting_local_variables", [](PlanningOwnerAccess &owner) {
            return NodeFactory<State>::make(owner);
        });
    }
public:
    class Handle final : public execution::PlanningHeapObject {
        using GCArgs = std::tuple<cppgc::Member<const VariableManager>>;
        friend struct NodeFactory<Handle>;
        static GCArgs prepare(PlanningOwnerAccess &access, PlanningBorrow<const VariableManager> value) {
            return {access.member(value)};
        }
    public:
        Handle(PlanningOwnerAccess &access, GCArgs &&args) noexcept : PlanningHeapObject(access), fields_(std::move(args)) {}
        template<class F> decltype(auto) run_with(F &&body) const {
            auto access = CurrentAccess::get();
            const auto context = state();
            // Both saved dependencies are pinned by the active owner frame.
            struct Restore {
                PlanningBorrow<const State> context;
                PlanningBorrow<const VariableManager> previous;
                ~Restore() { context->install(previous); }
            } restore{context, context->current()};
            context->install(access.local(fields_.get<0>()));
            return std::invoke(std::forward<F>(body));
        }
        void Trace(cppgc::Visitor *visitor) const override { fields_.Trace(visitor); }
    private:
        PlanningFields<cppgc::Member<const VariableManager>> fields_;
    };
    static PlanningBorrow<const Handle> create(PlanningBorrow<const VariableManager> manager) {
        auto access = CurrentAccess::get(); return NodeFactory<Handle>::make(access, std::move(manager));
    }
    static PlanningBorrow<const VariableManager> get() { return state()->current(); }
};
} // namespace cspark::catalyst
