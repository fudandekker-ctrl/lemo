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
// Spark 4.0.1 ExpressionsEvaluator.scala, fixed 29434ea766b0fc3c3bf6eaadb43a8f931133649e.
#include "lemo/catalyst/expressions/expressions_evaluator.hpp"
#include "lemo/catalyst/expressions/nondeterministic.hpp"
namespace lemo::catalyst {
ExpressionsEvaluator::RuntimePtr ExpressionsEvaluator::runtime() const {
    // Source lazy runtime construction is reached only when requested. No
    // successful cache or SQLConf-derived capacity is fabricated by this mock.
    throw std::logic_error("ExpressionsEvaluator SubExprEvaluationRuntime is not implemented (definition-only translation)");
}
Expression::Children ExpressionsEvaluator::prepare_expressions(const Expression::Children &expressions, bool enabled) const {
    Expression::Children cleaned;
    cleaned.reserve(expressions.size());
    for (auto expression : expressions) {
        if (!expression) throw std::invalid_argument("null ExpressionsEvaluator input");
        cleaned.push_back(expression->fresh_copy_if_contains_stateful_expression());
    }
    if (enabled) {
        (void)runtime();
        throw std::logic_error("ExpressionsEvaluator proxyExpressions is not implemented (definition-only translation)");
    }
    return cleaned;
}
void ExpressionsEvaluator::initialize_exprs(const Expression::Children &expressions, int32_t) const {
    for (auto expression : expressions) {
        if (!expression) throw std::invalid_argument("null ExpressionsEvaluator initialization input");
        expression->foreach([](const Expression::Ptr &node) {
            if (dynamic_cast<const Nondeterministic *>(&*node))
                throw std::logic_error("ExpressionsEvaluator native partition initialization is not implemented (definition-only translation)");
        });
    }
}
} // namespace lemo::catalyst
