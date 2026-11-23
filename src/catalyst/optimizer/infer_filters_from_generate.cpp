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
#include "cspark/catalyst/optimizer/infer_filters_from_generate.hpp"
#include "cspark/catalyst/optimizer/optimizer.hpp"
#include "cspark/catalyst/expressions/generators.hpp"
#include "cspark/catalyst/expressions/collection_operations.hpp"
#include "cspark/catalyst/expressions/null_expressions.hpp"
#include "cspark/catalyst/expressions/literal.hpp"
namespace cspark::catalyst {
bool InferFiltersFromGenerate::can_infer_filters(const Generator &generator) {
    return dynamic_cast<const ExplodeBase *>(&generator) || dynamic_cast<const Inline *>(&generator);
}
LogicalPlan::Ptr InferFiltersFromGenerate::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("InferFiltersFromGenerate: null plan");
    // The fixed source does not pass ruleId to this traversal.
    return plan->transform_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_pattern(TreePattern::GENERATE);
    }, unknown_rule_id, [&](const Ptr &node) -> std::optional<Ptr> {
        const auto *generate = dynamic_cast<const Generate *>(node.get());
        if (!generate || generate->outer() || !can_infer_filters(*generate->generator())) return {};
        const auto &children = generate->generator()->children();
        if (children.size() != 1) throw std::logic_error("InferFiltersFromGenerate requires one generator input");
        const auto &input = children.front();
        if (!dynamic_cast<const Attribute *>(input.get())) return {};
        if (!options_.bind_comparison) throw UnsupportedOptimizerPath("InferFiltersFromGenerate native comparison binding unavailable");
        auto size = std::make_shared<Size>(input, options_.legacy_size_of_null);
        auto zero = std::make_shared<Literal>(duckdb::Value::INTEGER(0));
        auto comparison = options_.bind_comparison(std::make_shared<GreaterThan>(size, zero));
        if (!comparison || !dynamic_cast<const GreaterThan *>(comparison.get()) || !comparison->binding_matches_input() ||
            !comparison->left()->fast_equals(*size) || !comparison->right()->fast_equals(*zero))
            throw std::invalid_argument("InferFiltersFromGenerate native comparison changed predicate contract");
        const auto filters = ExpressionSet({std::make_shared<IsNotNull>(input), comparison})
            .difference(generate->child()->constraints(options_.constraints).iterator());
        if (filters.empty()) return {};
        auto condition = filters.iterator().front();
        for (size_t i = 1; i < filters.iterator().size(); ++i)
            condition = std::make_shared<And>(condition, filters.iterator()[i], options_.conjunction);
        auto projection = options_.projection;
        projection.empty_to_null_ordering_compatible = false;
        return node->with_new_children({std::make_shared<Filter>(condition, generate->child(), projection)});
    });
}
} // namespace cspark::catalyst
