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
#include "cspark/catalyst/trees/planning_callable.hpp"
#include "cspark/catalyst/rules/rule.hpp"
#include "cspark/catalyst/plans/logical/logical_plan.hpp"
#include <functional>
namespace cspark::catalyst {
class ResolveRandomSeed final : public Rule<LogicalPlan> {
public:
    using SeedGenerator = PlanningClosure<int64_t()>;
    // Only the rule can create this closed native RNG/mutex payload. Callback
    // state is a separate traced field and is never hidden in the RNG owner.
    class NativeRandomState final {
        friend class ResolveRandomSeed;
        friend struct NativeQualification<NativeRandomState>;
        struct State;
        explicit NativeRandomState(std::shared_ptr<State> state) noexcept : state_(std::move(state)) {}
        std::shared_ptr<State> state_;
    public:
        NativeRandomState(const NativeRandomState &) = default;
        NativeRandomState(NativeRandomState &&) noexcept = default;
    };
private:
    using GeneratorStored = typename FieldCodec<SeedGenerator>::Stored;
    using RandomStored = QualifiedNative<NativeRandomState>;
    struct GCArgs { std::string name; std::tuple<GeneratorStored, RandomStored> fields; };
    friend struct NodeFactory<ResolveRandomSeed>;
    static GCArgs prepare(PlanningOwnerAccess &, SeedGenerator = {});
public:
    ResolveRandomSeed(PlanningOwnerAccess &access, GCArgs &&args) noexcept
        : Rule(access, std::move(args.name)), fields_(std::move(args.fields)) {}
    void Trace(cppgc::Visitor *visitor) const override { Rule<LogicalPlan>::Trace(visitor); fields_.Trace(visitor); }
    Ptr apply(const Ptr &) const override;
private:
    int64_t next_seed() const;
    PlanningFields<GeneratorStored, RandomStored> fields_;
};
template<> struct NativeQualification<ResolveRandomSeed::NativeRandomState> {
    static ResolveRandomSeed::NativeRandomState prepare(ResolveRandomSeed::NativeRandomState value) { return value; }
    static void validate(const ResolveRandomSeed::NativeRandomState &value) {
        if (!value.state_) throw std::invalid_argument("missing native random seed state");
    }
};
} // namespace cspark::catalyst
