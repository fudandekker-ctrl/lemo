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
#include "lemo/catalyst/analysis/resolve_functions.hpp"
#include "lemo/catalyst/analysis/unresolved_table_valued_function.hpp"
#include "lemo/catalyst/plans/logical/basic_logical_operators.hpp"
#include "lemo/catalyst/expressions/higher_order_functions.hpp"
#include "lemo/catalyst/expressions/unresolved_polymorphic_python_udtf.hpp"
#include "lemo/catalyst/expressions/python_udtf_analyze_result.hpp"
#include "lemo/catalyst/expressions/named_argument_expression.hpp"
namespace lemo::catalyst {
LogicalPlan::Ptr ResolveFunctions::apply(const Ptr &plan) const {
    if (!plan) throw std::invalid_argument("null ResolveFunctions plan");
    return plan->resolve_operators_up_with_pruning([](const TreePatternBits &bits) {
        return bits.contains_any_pattern({TreePattern::UNRESOLVED_FUNC,TreePattern::UNRESOLVED_FUNCTION,TreePattern::GENERATOR,
            TreePattern::UNRESOLVED_TABLE_VALUED_FUNCTION,TreePattern::UNRESOLVED_TVF_ALIASES});
    },rule_id(),[&](const Ptr &node) -> std::optional<Ptr> {
        if (const auto aliases = CurrentAccess::get().cast<const UnresolvedTVFAliases>(node);
                aliases && aliases->child()->resolved()) {
            return CurrentOrigin::with_origin(aliases->origin(), [&]() -> Ptr {
                const auto output = aliases->child()->output();
                if (aliases->output_names().size() != output.size()) {
                    std::string name;
                    for (const auto &part : aliases->name()) {
                        if (!name.empty()) name += '.';
                        name += '`';
                        for (char c : part) { name += c; if (c == '`') name += c; }
                        name += '`';
                    }
                    throw AnalysisException("NUM_TABLE_VALUE_ALIASES_MISMATCH", "",
                        {{"funcName", name}, {"aliasesNum", std::to_string(aliases->output_names().size())},
                         {"outColsNum", std::to_string(output.size())}}, aliases->origin(), "TVF output alias count mismatch");
                }
                auto access = CurrentAccess::get();
                Project::ProjectList projected;
                for (size_t i = 0; i < output.size(); ++i)
                    projected.push_back(NodeFactory<Alias>::make(access, output[i], aliases->output_names()[i]));
                return NodeFactory<Project>::make(access, std::move(projected), aliases->child());
            });
        }
        if (node->tree_pattern_bits().contains_any_pattern({TreePattern::UNRESOLVED_FUNC,
                TreePattern::UNRESOLVED_TABLE_VALUED_FUNCTION,TreePattern::UNRESOLVED_TVF_ALIASES}) ||
                (node->resolved() && node->tree_pattern_bits().contains_pattern(
                    TreePattern::FUNCTION_TABLE_RELATION_ARGUMENT_EXPRESSION)))
            throw UnsupportedAnalysisPath("ResolveFunctions function command/TVF/TABLE-argument descriptors");
        return node->transform_expressions_up_with_pruning([](const TreePatternBits &bits) {
            return bits.contains_any_pattern({TreePattern::UNRESOLVED_FUNCTION,TreePattern::GENERATOR});
        },rule_id(),[&](const Expression::Ptr &expression) -> std::optional<Expression::Ptr> {
            const auto u = CurrentAccess::get().cast<const UnresolvedFunction>(expression);
            if (u && FunctionResolution::has_lambda_and_resolved_arguments(u->arguments().to_vector())) {
                return CurrentOrigin::with_origin(u->origin(),[&]() -> Expression::Ptr {
                    const auto resolved = function_resolution()->resolve_builtin_or_temp_function(u->name_parts(),u->arguments().to_vector(),u);
                    if (!resolved) throw QueryCompilationErrors::unresolved_routine_error(u->name_parts(),{"system.builtin","system.session"},u->origin());
                    if (!dynamic_cast<const HigherOrderFunction *>(&*resolved))
                        throw AnalysisException("INVALID_LAMBDA_FUNCTION_CALL.NON_HIGHER_ORDER_FUNCTION","42K0D",{{"class",resolved->node_name()}},
                            u->origin(),"function does not accept lambda arguments");
                    return resolved;
                });
            }
            if (!expression->children_resolved()) return expression;
            if (u) return function_resolution()->resolve_function(u);
            if (const auto polymorphic = CurrentAccess::get().cast<const UnresolvedPolymorphicPythonUDTF>(expression)) {
                return CurrentOrigin::with_origin(polymorphic->origin(), [&]() -> Expression::Ptr {
                    auto access = CurrentAccess::get();
                    const auto arguments = polymorphic->children().to_vector();
                    const auto analyze = polymorphic->resolve_element_metadata()(polymorphic->table_function(), arguments);
                    if (!analyze) throw std::logic_error("polymorphic UDTF metadata resolver returned null");
                    Expression::Children rewritten;
                    for (auto argument : arguments) {
                        if (const auto named = access.cast<const NamedArgumentExpression>(argument)) {
                            if (const auto table = access.cast<const FunctionTableSubqueryArgumentExpression>(named->value())) {
                                rewritten.push_back(NodeFactory<NamedArgumentExpression>::make(access, named->key(),
                                    analyze->apply_to_table_argument(polymorphic->name(), table)));
                                continue;
                            }
                        }
                        if (const auto table = access.cast<const FunctionTableSubqueryArgumentExpression>(argument))
                            rewritten.push_back(analyze->apply_to_table_argument(polymorphic->name(), table));
                        else rewritten.push_back(argument);
                    }
                    return NodeFactory<PythonUDTF>::make(access, polymorphic->name(), polymorphic->table_function(),
                        analyze->schema(), PythonUDTF::AnalyzeResult(analyze->pickled_analyze_result()),
                        std::move(rewritten), polymorphic->eval_type(), polymorphic->udf_deterministic(), polymorphic->result_id());
                });
            }
            return {};
        });
    });
}
} // namespace lemo::catalyst
