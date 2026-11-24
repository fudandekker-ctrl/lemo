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
#include "cspark/catalyst/analysis/resolve_random_seed.hpp"
#include "cspark/catalyst/analysis/unresolved_seed.hpp"
#include "cspark/catalyst/expressions/random_expressions.hpp"
#include <random>
#include <mutex>
#include <cstring>
namespace cspark::catalyst {
struct ResolveRandomSeed::NativeRandomState::State {
    std::optional<std::mt19937_64> random;
    std::mutex mutex;
};
ResolveRandomSeed::GCArgs ResolveRandomSeed::prepare(PlanningOwnerAccess &access, SeedGenerator generator) {
    auto name = std::string("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveRandomSeed");
    auto stored = FieldCodec<SeedGenerator>::store(access, std::move(generator));
    auto random = NativeRandomState(std::make_shared<NativeRandomState::State>());
    return {std::move(name), {std::move(stored), qualify_native(std::move(random))}};
}
int64_t ResolveRandomSeed::next_seed() const {
    const auto &state = fields_.get<1>().get().state_;
    std::lock_guard<std::mutex> guard(state->mutex);
    auto access = CurrentAccess::get();
    const auto generator = FieldRead<GeneratorStored>::read(access, fields_.get<0>());
    if (generator) return generator();
    if (!state->random) {
        std::random_device entropy;
        std::seed_seq seed{entropy(), entropy(), entropy(), entropy()};
        state->random.emplace(seed);
    }
    const uint64_t bits = (*state->random)();
    int64_t result;
    static_assert(sizeof(result) == sizeof(bits));
    std::memcpy(&result, &bits, sizeof(result));
    return result;
}
LogicalPlan::Ptr ResolveRandomSeed::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveRandomSeed plan");
    const auto seeded = [](const TreePatternBits &bits) { return bits.contains_pattern(TreePattern::EXPRESSION_WITH_RANDOM_SEED); };
    return plan->resolve_operators_up_with_pruning(seeded, rule_id(), [&](const Ptr &node) -> std::optional<Ptr> {
        if (node->resolved()) return {};
        return node->transform_expressions_up_with_pruning(seeded, rule_id(), [&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto *random = dynamic_cast<const ExpressionWithRandomSeed *>(&*expression);
            if (random && random->seed_expression()->fast_equals(*UnresolvedSeed::instance()))
                return random->with_new_seed(next_seed());
            return {};
        });
    });
}
} // namespace cspark::catalyst
