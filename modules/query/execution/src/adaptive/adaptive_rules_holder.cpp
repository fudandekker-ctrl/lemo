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
// C++ adaptation of Spark 4.0.1 AdaptiveRulesHolder.scala,
// commit 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/execution/adaptive/adaptive_rules_holder.hpp"
namespace lemo::execution::adaptive {
namespace c = catalyst;
AdaptiveRulesHolder::GCArgs AdaptiveRulesHolder::prepare(PlanningOwnerAccess &access,
        PhysicalRules prep, LogicalRules runtime, PhysicalRules optimizer, PhysicalRules post) {
    const auto check = [](const auto &rules) {
        for (auto rule : rules) if (!rule) throw std::invalid_argument("null adaptive extension rule");
    };
    check(prep); check(runtime); check(optimizer); check(post);
    return {{c::FieldCodec<PhysicalRules>::store(access, prep), c::FieldCodec<LogicalRules>::store(access, runtime),
        c::FieldCodec<PhysicalRules>::store(access, optimizer), c::FieldCodec<PhysicalRules>::store(access, post)}};
}
AdaptiveRulesHolder::PhysicalRules AdaptiveRulesHolder::query_stage_prep_rules() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<Physical>::read(access, fields_.get<0>());
}
AdaptiveRulesHolder::LogicalRules AdaptiveRulesHolder::runtime_optimizer_rules() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<Logical>::read(access, fields_.get<1>());
}
AdaptiveRulesHolder::PhysicalRules AdaptiveRulesHolder::query_stage_optimizer_rules() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<Physical>::read(access, fields_.get<2>());
}
AdaptiveRulesHolder::PhysicalRules AdaptiveRulesHolder::query_post_planner_strategy_rules() const {
    auto access = c::CurrentAccess::get(); return c::FieldRead<Physical>::read(access, fields_.get<3>());
}
} // namespace lemo::execution::adaptive
