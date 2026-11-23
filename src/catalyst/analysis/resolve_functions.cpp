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
#include "cspark/catalyst/analysis/resolve_functions.hpp"
#include "cspark/catalyst/expressions/higher_order_functions.hpp"
namespace cspark::catalyst {
ResolveFunctions::ResolveFunctions(std::shared_ptr<FunctionResolution> functions)
    : Rule("org.apache.spark.sql.catalyst.analysis.Analyzer$ResolveFunctions"), function_resolution_(std::move(functions)) {
    if (!function_resolution_) throw std::invalid_argument("null ResolveFunctions dependency");
}
LogicalPlan::Ptr ResolveFunctions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveFunctions plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::UNRESOLVED_FUNC,TreePattern::UNRESOLVED_FUNCTION,TreePattern::GENERATOR,
            TreePattern::UNRESOLVED_TABLE_VALUED_FUNCTION,TreePattern::UNRESOLVED_TVF_ALIASES});
    },rule_id(),[&](const Ptr &node) -> std::optional<Ptr> {
        if (node->tree_pattern_bits().contains_any_pattern({TreePattern::UNRESOLVED_FUNC,
                TreePattern::UNRESOLVED_TABLE_VALUED_FUNCTION,TreePattern::UNRESOLVED_TVF_ALIASES,
                TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION}))
            throw UnsupportedAnalysisPath("ResolveFunctions function command/TVF/TABLE-argument descriptors");
        return node->transform_expressions_up_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_any_pattern({TreePattern::UNRESOLVED_FUNCTION,TreePattern::GENERATOR});
        },rule_id(),[&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto u = std::dynamic_pointer_cast<const UnresolvedFunction>(expression);
            if (u && FunctionResolution::has_lambda_and_resolved_arguments(u->arguments())) {
                return CurrentOrigin::with_origin(u->origin(),[&]() -> Expression::Ptr {
                    const auto resolved = function_resolution_->resolve_builtin_or_temp_function(u->name_parts(),u->arguments(),u);
                    if (!resolved) throw QueryCompilationErrors::unresolved_routine_error(u->name_parts(),{"system.builtin","system.session"},u->origin());
                    if (!dynamic_cast<const HigherOrderFunction *>(resolved.get()))
                        throw AnalysisException("INVALID_LAMBDA_FUNCTION_CALL.NON_HIGHER_ORDER_FUNCTION","42K0D",{{"class",resolved->node_name()}},
                            u->origin(),"function does not accept lambda arguments");
                    return resolved;
                });
            }
            if (!expression->children_resolved()) return expression;
            if (u) return function_resolution_->resolve_function(u);
            return {};
        });
    });
}
} // namespace cspark::catalyst
